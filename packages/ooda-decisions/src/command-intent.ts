/** What a tool call does, judged by its commands rather than by text fragments. `runner`, `log`, and `poll` veto `read`. */
export interface CallIntent {
  /** Runs a test/build/lint tool. */
  runner: boolean;
  /** Prints logs or operational metadata (`tail`, `kubectl logs`, `git show-ref`, `cat x.log`). */
  log: boolean;
  /** Collects a background process's output through Codemode `tools.process`. */
  poll: boolean;
  /** Prints file, diff, or document content the agent asked to see. */
  read: boolean;
  /** Prints code-search matches (`grep`, `rg`, `git grep`), not another command's output filtered through one. */
  search: boolean;
  /** Prints nothing of its own (`cd`, `export`), so it cannot mix other output into a search listing. */
  quiet: boolean;
}

interface Command {
  words: string[];
  /** Files read through `<`. */
  inputs: string[];
  /** Stdout goes to a file, so the call does not show it. */
  redirected: boolean;
}
type Pipeline = Command[];

/** An open command list: the script itself, or a substitution that ends at `close`. */
interface Frame {
  close?: ")" | "`";
  pipeline: Pipeline;
  command: Command;
  word?: string;
  /** Part of the word is quoted, which keeps a heredoc with that delimiter literal. */
  quoted: boolean;
  redirect?: "input" | "output" | "heredoc" | "heredoc-tabs" | "ignored";
  /** Open subshell parentheses. */
  depth: number;
  /** Inside double quotes or an unquoted heredoc body, where only substitutions are special. */
  expandOnly: boolean;
}

const newCommand = (): Command => ({ words: [], inputs: [], redirected: false });
const newFrame = (close?: Frame["close"], expandOnly = false): Frame =>
  ({ close, pipeline: [], command: newCommand(), quoted: false, depth: 0, expandOnly });

/**
 * Splits shell source into pipelines, honoring quotes, escapes, comments, redirects, and heredocs. Subshells are
 * flattened into `pipelines`; `$(...)`, backticks, and `<(...)` go to `substitutions`, as their output is not displayed.
 * Nesting lives in `frames` and heredoc bodies in `sources`, so no input can exhaust the call stack.
 */
function parseShell(script: string): { pipelines: Pipeline[]; substitutions: Pipeline[] } {
  const pipelines: Pipeline[] = [];
  const substitutions: Pipeline[] = [];
  const sources = [{ source: script, heredoc: false }];
  for (const { source, heredoc } of sources) {
    const frames = [newFrame(undefined, heredoc)];
    const heredocs: { delimiter: string; stripTabs: boolean; literal: boolean }[] = [];
    const lastArithmeticEnd = source.lastIndexOf("))");
    let frame = frames[0]!;
    let at = 0;

    const append = (text: string) => { frame.word = (frame.word ?? "") + text; };
    const endWord = () => {
      const { word, redirect, command, quoted } = frame;
      if (word === undefined) return;
      if (!redirect) command.words.push(word);
      else if (redirect === "input") command.inputs.push(word);
      else if (redirect === "output") command.redirected ||= !/^\/dev\/std(?:out|err)$/u.test(word);
      else if (redirect !== "ignored") heredocs.push({ delimiter: word, stripTabs: redirect === "heredoc-tabs", literal: quoted });
      frame.word = frame.redirect = undefined;
      frame.quoted = false;
    };
    const endCommand = () => {
      endWord();
      if (frame.command.words.length) frame.pipeline.push(frame.command);
      frame.command = newCommand();
    };
    const endPipeline = () => {
      endCommand();
      if (frame.pipeline.length) (heredoc || frames.length > 1 ? substitutions : pipelines).push(frame.pipeline);
      frame.pipeline = [];
    };
    const open = (length: number, close: ")" | "`") => {
      at += length;
      frames.push(frame = newFrame(close));
    };
    const closeFrame = () => {
      endPipeline();
      frames.pop();
      frame = frames.at(-1)!;
      append("$_");
    };
    /** Skips `$((...))` or opens a `$(...)` or backtick substitution; both also expand inside double quotes. */
    const expansion = (): boolean => {
      if (source.startsWith("$((", at) && at < lastArithmeticEnd) {
        at = source.indexOf("))", at) + 2;
        append("$_");
      } else if (source.startsWith("$(", at)) open(2, ")");
      else if (source[at] === "`" && frame.close !== "`") open(1, "`");
      else return false;
      return true;
    };
    /** Skips the pending heredoc bodies, queueing those the shell expands. */
    const skipHeredocs = () => {
      for (const { delimiter, stripTabs, literal } of heredocs.splice(0)) {
        const start = at;
        let end = at;
        while (at < source.length) {
          const newline = source.indexOf("\n", at);
          const line = source.slice(at, newline < 0 ? undefined : newline);
          at = newline < 0 ? source.length : newline + 1;
          if ((stripTabs ? line.replace(/^\t+/u, "") : line) === delimiter) break;
          end = at;
        }
        const body = literal ? "" : source.slice(start, end);
        if (/\$\(|`/u.test(body)) sources.push({ source: body, heredoc: true });
      }
    };

    while (at < source.length) {
      const char = source[at]!;
      if (char === "\\") {
        if (source[at + 1] !== "\n") {
          append(source[at + 1] ?? "");
          frame.quoted = true;
        }
        at += 2;
      } else if (frame.expandOnly) {
        // The outermost frame of a heredoc body has no closing quote.
        if (char === '"' && !(heredoc && frames.length === 1)) {
          frame.expandOnly = false;
          at++;
        } else if (!expansion()) {
          append(char);
          at++;
        }
      } else if (char === "'") {
        const end = source.indexOf("'", at + 1);
        append(source.slice(at + 1, end < 0 ? undefined : end));
        frame.quoted = true;
        at = end < 0 ? source.length : end + 1;
      } else if (char === '"') {
        append("");
        frame.quoted = frame.expandOnly = true;
        at++;
      } else if (char === frame.close && !frame.depth) {
        closeFrame();
        at++;
      } else if (expansion()) {
        continue;
      } else if (char === "#" && frame.word === undefined) {
        const end = source.indexOf("\n", at);
        at = end < 0 ? source.length : end;
      } else if (char === "\n") {
        // A newline after `|` continues the pipeline.
        endWord();
        if (frame.command.words.length || !frame.pipeline.length) endPipeline();
        at++;
        skipHeredocs();
      } else if (char === "<" || char === ">" || source.startsWith("&>", at)) {
        const fd = frame.word !== undefined && /^\d+$/u.test(frame.word) ? frame.word : undefined;
        if (fd) frame.word = undefined;
        endWord();
        const operator = /^(?:<<<|<<-|<<|<&|<>|<\(|<|&>>|&>|>>|>\||>&|>\(|>)/u.exec(source.slice(at, at + 3))![0];
        if (operator.endsWith("(")) {
          open(2, ")");
          continue;
        }
        at += operator.length;
        frame.redirect = operator === "<<" ? "heredoc" : operator === "<<-" ? "heredoc-tabs"
          : operator === "<" || operator === "<>" ? "input"
          : operator.startsWith("<") || (operator === ">&" && /[\d-]/u.test(source[at] ?? "")) || (fd && fd !== "1") ? "ignored"
          : "output";
      } else if (char === "|" && source[at + 1] !== "|") {
        endCommand();
        at += source[at + 1] === "&" ? 2 : 1;
      } else if (/[;&|()]/u.test(char)) {
        endPipeline();
        if (char === "(") frame.depth++;
        else if (char === ")" && frame.depth) frame.depth--;
        at += source[at + 1] === char && /[;&|]/u.test(char) ? 2 : 1;
      } else if (/\s/u.test(char)) {
        endWord();
        at++;
      } else {
        append(char);
        at++;
      }
    }
    while (frames.length > 1) closeFrame();
    // A heredoc body is text: only the substitutions in it are commands.
    if (!heredoc) endPipeline();
  }
  return { pipelines, substitutions };
}

const words = (text: string): ReadonlySet<string> => new Set(text.split(" "));
const table = <T>(entries: Record<string, T>): ReadonlyMap<string, T> => new Map(Object.entries(entries));

const DOCKER_OPTIONS = words("-H --host -c --context -l --log-level --config -f --file -p --project-name --profile --env-file");
const KUBECTL_OPTIONS = words("-n --namespace --context --cluster --kubeconfig -s --server --user --token");
const SHELLS = words("sh bash zsh dash");
const SHELL_OPTIONS = words("--rcfile --init-file");
/** Options that consume the next argument, for commands whose operands matter. */
const VALUE_OPTIONS = table({
  env: words("-u --unset -C --chdir -S"), timeout: words("-s --signal -k --kill-after"), gtimeout: words("-s --signal -k --kill-after"),
  nice: words("-n"), time: words("-f -o"), exec: words("-a"), stdbuf: words("-i -o -e"), sudo: words("-u -g"),
  xargs: words("-n -I -P -L -d -s -E -a"), npx: words("-p --package"), uvx: words("--from --with -p --python"),
  uv: words("--with --with-requirements --from -p --python --directory --project --group --extra --env-file --package"),
  poetry: words("-C --directory -P --project"), npm: words("--prefix -w --workspace"), pnpm: words("-C --dir -F --filter"),
  yarn: words("--cwd"), bun: words("--cwd --filter"), cargo: words("-C --config -Z --manifest-path"), go: words("-C"),
  swift: words("--package-path"), python: words("-X -W -c"),
  git: words("-C -c --git-dir --work-tree --namespace --config-env"),
  docker: DOCKER_OPTIONS, "docker-compose": DOCKER_OPTIONS, podman: DOCKER_OPTIONS, kubectl: KUBECTL_OPTIONS, oc: KUBECTL_OPTIONS,
  head: words("-n --lines -c --bytes"), nl: words("-b -d -f -h -i -l -n -s -v -w"), sed: words("-e --expression -f --file"),
  jq: words("--indent -L -f --from-file"), "json.tool": words("--indent"),
  ...Object.fromEntries([...SHELLS].map(name => [name, SHELL_OPTIONS])),
});

/** Commands that run their operands as another command. */
const WRAPPERS = words("env command time timeout gtimeout nice nohup exec stdbuf sudo xargs npx bunx pnpx uvx");
/** Commands that do so behind a subcommand. */
const SUBCOMMAND_WRAPPERS = table({
  uv: words("run"), poetry: words("run"), pipenv: words("run"), bundle: words("exec"), npm: words("exec x"),
  pnpm: words("exec dlx"), yarn: words("exec dlx"), bun: words("x"),
});
/** `yarn jest` runs the `jest` binary. */
const BINARY_SHORTHAND = words("pnpm yarn bun");
const KEYWORDS = words("if then elif else while until do ! { }");

const SCRIPTS = "test t run run-script build ci install i lint check typecheck format";
/** Test/build/lint tools; a set limits the match to those subcommands. */
const RUNNERS = table<ReadonlySet<string> | undefined>({
  ...Object.fromEntries(("pytest py.test unittest tox nox jest vitest mocha tsc eslint biome ruff mypy black golangci-lint credo verilator "
    + "make gmake cmake ctest ninja gradle gradlew mvn mvnw bazel xcodebuild rspec").split(" ").map(name => [name, undefined])),
  npm: words(SCRIPTS), pnpm: words(SCRIPTS), bun: words(SCRIPTS), yarn: words(`${SCRIPTS} workspace workspaces`),
  cargo: words("test t build b check c clippy nextest bench run r doc fmt fix install"), go: words("test build vet"),
  swift: words("test build"), mix: words("test compile credo dialyzer format"), dune: words("build runtest test exec"),
});

const LOG_COMMANDS = words("tail journalctl dmesg");
const LOG_SUBCOMMANDS = words("docker docker-compose podman kubectl oc");
const LOG_GROUPS = words("compose container service");
const GIT_METADATA = words("show-ref show-branch diff-tree diff-index diff-files");
/** Later pipeline stages that slice or reformat a read without turning it into something else. */
const FILTERS = words("head tail sed nl jq json.tool grep egrep fgrep rg awk gawk cut sort uniq tr cat column fold tac rev less more tee");

const SEARCHES = words("grep egrep fgrep rg ag ack");
/** Commands that print nothing, or (`date`, `pwd`) one line that `previewSearchListing` keeps as a heading. */
const SETUP = words("cd export set unset shopt true false : test [ [[ mkdir for done fi date pwd");

const LOG_FILE = /\.log(?:\.\d+)?$|^\/(?:private\/)?var\/log\//iu;
const DIFF_SUMMARY = /^(?:-s|--(?:no-patch|stat|numstat|shortstat|dirstat|name-only|name-status|raw|summary|compact-summary|check)(?:=.*)?)$/u;
const DIFF_PATCH = /^(?:-p|-u|-U\d*|--patch(?:-with-\w+)?|--unified(?:=.*)?|--binary)$/u;

/** Index of the first argument that is neither an option nor an option value; `args.length` if there is none. */
function firstOperand(name: string, args: readonly string[], from = 0): number {
  const valued = VALUE_OPTIONS.get(name);
  for (let i = from; i < args.length; i++) {
    const arg = args[i]!;
    if (arg === "--") return i + 1;
    if (!/^[-+]./u.test(arg)) return i;
    // The last flag of a cluster takes the value (`sed -ne '1,5p'`), as does any shell `o` (`bash -euo pipefail`).
    if (valued?.has(arg) || (/^-[a-zA-Z]{2,}$/u.test(arg) && valued?.has(`-${arg.at(-1)}`))
      || (SHELLS.has(name) && /^[-+][a-zA-Z]*[oO]/u.test(arg))) i++;
  }
  return args.length;
}

function operandsOf(name: string, args: readonly string[]): string[] {
  const operands: string[] = [];
  for (let i = firstOperand(name, args); i < args.length; i = firstOperand(name, args, i + 1)) {
    if (args[i - 1] === "--") return [...operands, ...args.slice(i)];
    operands.push(args[i]!);
  }
  return operands;
}

/** Drops keywords, assignments, and wrappers down to the program that runs, without its path or `@version`. */
function resolveCommand(argv: readonly string[]): { name: string; args: readonly string[]; operands: readonly string[] } | undefined {
  for (let at = 0; ; ) {
    while (at < argv.length && (KEYWORDS.has(argv[at]!) || /^[A-Za-z_]\w*\+?=/u.test(argv[at]!))) at++;
    if (at >= argv.length) return;
    const base = argv[at]!.replace(/^.*\//su, "").replace(/(?<=.)@.*$/su, "");
    const name = /^python[\d.]*$/u.test(base) ? "python" : base;
    const first = firstOperand(name, argv, at + 1);
    const subcommand = argv[first];
    const isLookup = name === "command" && /^-[vV]$/u.test(argv[at + 1] ?? "");
    if (WRAPPERS.has(name) && !isLookup) at = name.endsWith("timeout") ? first + 1 : first;
    else if (name === "python" && first > at + 1 && /^-\w*m$/u.test(argv[first - 1]!)) at = first;
    else if (SUBCOMMAND_WRAPPERS.get(name)?.has(subcommand ?? "")) at = firstOperand(name, argv, first + 1);
    else if (BINARY_SHORTHAND.has(name) && subcommand && !RUNNERS.get(name)?.has(subcommand)) at = first;
    else {
      const args = argv.slice(at + 1);
      return { name, args, operands: operandsOf(name, args) };
    }
  }
}

export const intent = (kind?: keyof CallIntent): CallIntent => ({ runner: kind === "runner", log: kind === "log", poll: kind === "poll",
  read: kind === "read", search: kind === "search", quiet: kind === "quiet" });
export const merge = (intents: readonly CallIntent[]): CallIntent => ({
  runner: intents.some(i => i.runner), log: intents.some(i => i.log), poll: intents.some(i => i.poll), read: intents.some(i => i.read),
  // One other producer and the output is no longer just a listing.
  search: intents.some(i => i.search) && intents.every(i => i.search || i.quiet), quiet: intents.every(i => i.quiet),
});

function gitIntent(args: readonly string[]): CallIntent {
  const at = firstOperand("git", args);
  const subcommand = args[at] ?? "";
  if (GIT_METADATA.has(subcommand)) return intent("log");
  if (subcommand === "grep") return intent("search");
  if (subcommand !== "show" && subcommand !== "diff") return intent();
  const separator = args.indexOf("--", at);
  const options = args.slice(at + 1, separator < 0 ? undefined : separator);
  return intent(!options.some(o => DIFF_SUMMARY.test(o)) || options.some(o => DIFF_PATCH.test(o)) ? "read" : undefined);
}

/** Whether a content reader prints a file: `files` still includes any `sed` script or `jq` filter. */
function printsFile(name: string, args: readonly string[], files: readonly string[]): boolean {
  const flag = (letter: string, ...long: string[]) =>
    args.some(arg => long.includes(arg) || (/^-[a-zA-Z]+$/u.test(arg) && arg.includes(letter)));
  switch (name) {
    case "cat": case "head": case "nl": case "json.tool":
      return files.length > 0;
    case "sed":
      return flag("n", "--quiet", "--silent") && !flag("i", "--in-place")
        && files.length > (flag("e", "--expression") || flag("f", "--file") ? 0 : 1);
    case "jq":
      return (files.includes(".") || flag("c", "--compact-output")) && !flag("n", "--null-input") && files.length > 1;
    default:
      return false;
  }
}

function commandIntent({ words: argv, inputs }: Command): CallIntent & { filter: boolean } {
  const command = resolveCommand(argv);
  if (!command) return { ...intent("quiet"), filter: false };
  const { name, args, operands } = command;
  const filter = FILTERS.has(name);
  const [first = "", second = ""] = operands;
  if (SHELLS.has(name) && args.slice(0, args.indexOf(first)).some(arg => /^-[a-zA-Z]*c/u.test(arg))) return { ...shellIntent(first), filter };
  if (RUNNERS.has(name)) {
    const subcommands = RUNNERS.get(name);
    if (!subcommands || subcommands.has(first) || (name === "yarn" && !args.length)) return { ...intent("runner"), filter };
  }
  if (LOG_COMMANDS.has(name)
    || (LOG_SUBCOMMANDS.has(name) && (first === "logs" || (LOG_GROUPS.has(first) && second === "logs")))) return { ...intent("log"), filter };
  if (name === "git") return { ...gitIntent(args), filter };
  if (SEARCHES.has(name)) return { ...intent("search"), filter };
  if (SETUP.has(name)) return { ...intent("quiet"), filter };
  const files = [...operands, ...inputs].filter(file => file !== "-");
  if (!printsFile(name, args, files)) return { ...intent(), filter };
  return { ...intent(files.some(file => LOG_FILE.test(file)) ? "log" : "read"), filter };
}

/**
 * A runner counts at any stage; otherwise the producer decides, and only plain filters keep a read a read. Output sent
 * to a file is neither read nor log.
 */
function pipelineIntent(pipeline: Pipeline): CallIntent {
  const [producer, ...rest] = pipeline.map(commandIntent);
  const visible = !pipeline.some(command => command.redirected);
  // `find | xargs grep` searches files; `make | grep` only filters what make printed.
  const search = Math.max(0, pipeline.findIndex(({ words: [name] }) => name === "xargs"));
  const stages = [producer!, ...rest];
  return {
    ...intent(),
    runner: producer!.runner || rest.some(stage => stage.runner),
    log: visible && producer!.log,
    read: visible && producer!.read && rest.every(stage => stage.filter),
    search: visible && stages[search]!.search && stages.slice(search + 1).every(stage => stage.filter),
    quiet: stages.every(stage => stage.quiet),
  };
}

export function shellIntent(source: string): CallIntent {
  const { pipelines, substitutions } = parseShell(source);
  const result = merge(pipelines.map(pipelineIntent));
  return { ...result, runner: result.runner || substitutions.some(pipeline => pipelineIntent(pipeline).runner) };
}

interface JsScan {
  source: string;
  code: string;
  literals: ReadonlyMap<number, number>;
  expressions: ReadonlyMap<number, number>;
}

const JS_OPAQUE = /\/\/[^\n]*|\/\*[\s\S]*?\*\/|'(?:\\[\s\S]|[^'\\\n])*'?|"(?:\\[\s\S]|[^"\\\n])*"?|\/(?<=(?:^|[(,=:[!&|?{};>]|\breturn)\s*\/)(?![/*])(?:\\.|\[(?:\\.|[^\]\\\n])*\]|[^/\\[\n])+\//uy;

/**
 * Blanks comments, regex literals, and string contents (keeping quoted property names and `${...}` code) at the same
 * length, so calls can be matched as code. `literals` maps each string's opening quote to its closing one, and
 * `expressions` each `${` to its closing brace.
 */
function scanJs(source: string): JsScan {
  const literals = new Map<number, number>();
  const expressions = new Map<number, number>();
  /** Open templates, innermost last; `braces` counts the open braces of the `${...}` at `expression`. */
  const templates: { start: number; expression: number; braces: number }[] = [];
  let inTemplate = false;
  let code = "";
  for (let at = 0; at < source.length; at = code.length) {
    const char = source[at]!;
    const template = templates.at(-1);
    if (inTemplate) {
      if (char === "`") {
        literals.set(templates.pop()!.start, at);
        inTemplate = false;
        code += char;
      } else if (source.startsWith("${", at)) {
        template!.braces = 0;
        template!.expression = at;
        inTemplate = false;
        code += "${";
      } else code += char === "\\" ? "  " : " ";
      continue;
    }
    JS_OPAQUE.lastIndex = at;
    const opaque = JS_OPAQUE.exec(source)?.[0];
    if (opaque) {
      const quoted = char === "'" || char === '"';
      const key = quoted && /^.\w+.$/u.test(opaque) && /^\s*:/u.test(source.slice(at + opaque.length, at + opaque.length + 8));
      if (quoted) literals.set(at, at + opaque.length - 1);
      code += key ? opaque : (quoted ? char : " ").padEnd(opaque.length);
      continue;
    }
    if (char === "`") {
      templates.push({ start: at, expression: at, braces: 0 });
      inTemplate = true;
    } else if (template && char === "{") template.braces++;
    else if (template && char === "}" && template.braces-- === 0) {
      expressions.set(template.expression, at);
      inTemplate = true;
    }
    code += char;
  }
  return { source, code, literals, expressions };
}

const JS_ESCAPES: Readonly<Record<string, string>> = { n: "\n", t: "\t", "\n": "" };
/** `tools.name(`, or `process(` destructured from `tools`. */
const TOOL_CALL = /(?<![.\w$])(?:tools\s*\??\.\s*(?=\w)|(?=process\b))(\w+)\s*(?:\?\.\s*)?\(/gu;
const LOAD_CALL = /(?<![.\w$])load\s*\(/u;
export const READ_TOOLS = words("read_file web_fetch sessions_history");

/** End of the argument list that opens just before `start`. */
function argumentsEnd(code: string, start: number): number {
  let end = start;
  for (let depth = 1; end < code.length; end++) {
    if (code[end] === "(") depth++;
    else if (code[end] === ")" && !--depth) break;
  }
  return end;
}

/** The text of the literal at `quote`, split at its `${...}` expressions, and the range of each expression. */
function literalParts({ source, code, literals, expressions }: JsScan, quote: number): { texts: string[]; ranges: [number, number][] } {
  const end = literals.get(quote) ?? source.length;
  const isRaw = code.endsWith("String.raw", quote);
  const cook = (from: number, to: number) => {
    const text = source.slice(from, to);
    return isRaw ? text : text.replace(/\\([\s\S])/gu, (_, char: string) => JS_ESCAPES[char] ?? char);
  };
  const texts: string[] = [];
  const ranges: [number, number][] = [];
  let at = quote + 1;
  if (source[quote] === "`") for (const { index } of code.slice(at, end).matchAll(/\$\{/gu)) {
    const start = quote + 1 + index;
    if (start < at) continue; // Inside the previous expression.
    const close = expressions.get(start) ?? end;
    texts.push(cook(at, start));
    ranges.push([start + 2, close]);
    at = close + 1;
  }
  return { texts: [...texts, cook(at, end)], ranges };
}

/** String literals in an expression, except those `JSON.stringify` turns into one quoted shell word. */
function expressionLiterals(scan: JsScan, [start, end]: [number, number]): string[] {
  const found: string[] = [];
  let at = start;
  for (const { index, 0: token } of scan.code.slice(start, end).matchAll(/\bJSON\.stringify\(|["'`]/gu)) {
    const position = start + index;
    if (position < at) continue;
    if (token.length > 1) at = argumentsEnd(scan.code, position + token.length);
    else if (scan.literals.has(position)) found.push(literalParts(scan, position).texts.join("$_"));
  }
  return found;
}

/**
 * The value of the literal at `quote`, with each `${...}` as `$_`, and `variants` that show what its expressions can
 * insert: the nth variant fills every expression with its nth string literal.
 */
function literalValue(scan: JsScan, quote: number): { value: string; variants: string[] } {
  const { texts, ranges } = literalParts(scan, quote);
  const fills = ranges.map(range => expressionLiterals(scan, range));
  const count = fills.reduce((most, fill) => Math.max(most, fill.length), 0);
  return {
    value: texts.join("$_"),
    variants: Array.from({ length: count }, (_, n) =>
      texts.map((text, i) => i ? (fills[i - 1]![n] ?? fills[i - 1]!.at(-1) ?? "$_") + text : text).join("")),
  };
}

/** Literal `command` and `action` values in the argument list that opens just before `start`. */
function* processArguments(scan: JsScan, start: number) {
  const args = scan.code.slice(start, argumentsEnd(scan.code, start));
  for (const match of args.matchAll(/\b(command|action)["']?\s*:\s*(?:String\.raw)?(?=["'`])/gu)) {
    yield { key: match[1], ...literalValue(scan, start + match.index + match[0].length) };
  }
}

/** `eval(load("helper"))` and `new Function(...)` run code the script does not show, so its visible calls prove nothing. */
const DYNAMIC_CODE = /\beval\b|\b(?:Async)?Function\b/u;

/** A Codemode script that calls the store's `load(...)` and at least one read tool, and no other tool. */
export function isStandaloneLoad(source: string): boolean {
  const { code } = scanJs(source);
  const calls = [...code.matchAll(TOOL_CALL)];
  return LOAD_CALL.test(code) && !DYNAMIC_CODE.test(code) && calls.length > 0 && calls.every(call => READ_TOOLS.has(call[1]!));
}

/** A Codemode script whose only tool calls are `read_file`: a file the agent asked to see, byte for byte. */
export function isRawFileRead(source: string): boolean {
  const calls = [...scanJs(source).code.matchAll(TOOL_CALL)];
  return calls.length > 0 && calls.every(call => call[1] === "read_file");
}

/** Judges a Codemode script by its read-tool calls and the literal shell commands and actions it gives `tools.process`. */
export function codemodeIntent(source: string, isLogAction: (action: string) => boolean): CallIntent {
  const scan = scanJs(source);
  const calls = [...scan.code.matchAll(TOOL_CALL)];
  // Hosts may pass a bare command line as the script; only its runners matter.
  if (!calls.length) return { ...intent("quiet"), runner: shellIntent(source).runner };
  const intents = calls.map(call => {
    if (READ_TOOLS.has(call[1]!)) return intent("read");
    if (call[1] !== "process") return intent();
    return merge([...processArguments(scan, call.index + call[0].length)].map(({ key, value, variants }) =>
      key === "command"
        ? merge([shellIntent(value), ...variants.map(variant => intent(shellIntent(variant).runner ? "runner" : "quiet"))])
        : intent(isLogAction(value) ? "poll" : "quiet")));
  });
  const merged = merge(intents);
  return { ...merged, read: merged.read && !DYNAMIC_CODE.test(scan.code) };
}
