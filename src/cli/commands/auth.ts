import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { createInterface } from "node:readline";
import { Writable } from "node:stream";
import { InMemoryCredentialStore } from "@earendil-works/pi-ai";
import type { AuthEvent, AuthInteraction, AuthPrompt, AuthType, Credential } from "@earendil-works/pi-ai";
import { CredentialSynchronizationError, type ModelRuntime } from "@earendil-works/pi-coding-agent";
import { maskSecretText } from "@unblocklabs/ooda-sdk";
import { errorMessage } from "../../core/errors.ts";
import { createPiModelRuntime, piAuthPath } from "../../runners/pi-runner.ts";
import type { OodaConfig } from "../../types.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { cliChoice, parseArgs, printJson, str, usage, type CommandContext } from "../context.ts";
import { CliError, EXIT } from "../errors.ts";

const usages = {
  status: "ooda auth status [--provider <id>]",
  login: "ooda auth login <provider> [--type oauth|api_key]",
  logout: "ooda auth logout <provider>",
};

/** Reads auth.json without creating, locking or refreshing it. Parse errors quote file contents, so they are never shown. */
function readCredentials(authPath: string): Map<string, Credential> {
  let text: string;
  try { text = fs.readFileSync(authPath, "utf8"); }
  catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; return new Map(); }
  const trimmed = text.replace(/^\uFEFF/u, "").trim();
  if (!trimmed) return new Map();
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
      const entries = Object.entries(parsed as Record<string, Credential>);
      if (entries.every(([, credential]) => credential && typeof credential === "object"
        && (credential.type === "oauth" || credential.type === "api_key"))) return new Map(entries);
    }
  } catch { /* Reported below. */ }
  throw new CliError("INVALID_AUTH_FILE", `Not a valid Pi credential file: ${authPath}`, EXIT.ATTENTION);
}

/** Undefined for API keys and for OAuth credentials that never expire (stored with an out-of-range sentinel). */
function expiry(credential: Credential): string | undefined {
  if (credential.type !== "oauth") return undefined;
  const date = new Date(credential.expires);
  return Number.isNaN(date.getTime()) ? undefined : date.toISOString();
}

function requireProvider(runtime: ModelRuntime, id: string) {
  const provider = runtime.getProvider(id);
  if (provider) return provider;
  const oauth = runtime.getProviders().filter(({ auth }) => auth.oauth).map((entry) => entry.id);
  throw usage(`Unknown Pi provider: ${id} (OAuth providers: ${oauth.join(", ")})`);
}

async function status(config: OodaConfig, authPath: string, requested: string | undefined) {
  const stored = readCredentials(authPath);
  const credentials = new InMemoryCredentialStore();
  for (const [id, credential] of stored) await credentials.modify(id, async () => credential);
  // Reading from a copy in memory, nothing here can refresh a token or write auth.json.
  const runtime = await createPiModelRuntime(config.runtime.providers, { credentials });
  try {
    if (requested) requireProvider(runtime, requested);
    const primary = config.runtime.provider;
    const ids = new Set([primary, ...(requested ? [requested] : []),
      ...runtime.getProviders().filter(({ auth }) => auth.oauth).map(({ id }) => id)]);
    return {
      authPath,
      credentials: [...stored].map(([provider, credential]) => ({
        provider, type: credential.type, expiresAt: expiry(credential),
        // An expired access token is normal: the next turn refreshes it.
        ...(credential.type === "oauth" && { expired: credential.expires <= Date.now() }),
      })),
      primary,
      providers: await Promise.all([...ids].map(async (id) => {
        const provider = runtime.getProvider(id);
        const check = await runtime.checkAuth(id);
        return { provider: id, name: provider?.name, oauthSupported: Boolean(provider?.auth.oauth),
          configured: check !== undefined, type: check?.type, source: check?.source };
      })),
    };
  } finally { await runtime.dispose(); }
}

/**
 * Pi's login prompts over a terminal or piped answers (one per line). Everything is written to `output` (stderr), so
 * stdout carries only the final JSON. A secret is not echoed on a terminal.
 */
export function authTerminal(input: NodeJS.ReadableStream & { isTTY?: boolean }, output: NodeJS.WritableStream):
  { interaction: AuthInteraction; close(): void } {
  const terminal = input.isTTY === true;
  const cancelled = new AbortController();
  const answers: string[] = [];
  let waiter: { resolve(line: string): void; reject(reason: unknown): void } | undefined;
  let closed = false;
  let muted = !terminal; // Piped input needs no prompt marker or line editing.
  const echo = new Writable({ write(chunk, _encoding, done) { if (!muted) output.write(chunk); done(); } });
  const lines = createInterface({ input, output: echo, terminal, prompt: "> " });
  const inputClosed = () => new CliError("AUTH_INPUT_CLOSED",
    "Input closed before the login finished: run it in an interactive terminal, or pipe one answer per line on stdin");
  lines.on("line", (line) => {
    const waiting = waiter;
    waiter = undefined; // Piped lines arrive together: the next one belongs to the next prompt.
    if (waiting) waiting.resolve(line);
    else if (!terminal) answers.push(line); // A stray Enter on a terminal must not answer the next prompt.
  });
  lines.on("close", () => { closed = true; waiter?.reject(inputClosed()); });
  lines.on("SIGINT", () => cancelled.abort(new CliError("AUTH_CANCELLED", "Login cancelled")));

  const ask = async (secret: boolean, promptSignal?: AbortSignal): Promise<string> => {
    const signal = promptSignal ? AbortSignal.any([cancelled.signal, promptSignal]) : cancelled.signal;
    signal.throwIfAborted();
    const answer = answers.shift();
    if (answer !== undefined) return answer;
    if (closed) throw inputClosed();
    let abort = () => {};
    try {
      return await new Promise<string>((resolve, reject) => {
        waiter = { resolve, reject };
        abort = () => reject(signal.reason);
        signal.addEventListener("abort", abort, { once: true });
        lines.prompt();
        muted ||= secret;
      });
    } catch (err) {
      if (terminal && !muted) output.write("\n"); // Whatever is printed next starts on its own line.
      throw err;
    } finally {
      waiter = undefined;
      signal.removeEventListener("abort", abort);
      if (terminal && muted) output.write("\n");
      muted = !terminal;
    }
  };

  const prompt = async (request: AuthPrompt): Promise<string> => {
    const hint = request.type !== "select" && request.placeholder ? ` (${request.placeholder})` : "";
    output.write(`\n${request.message}${hint}\n`);
    if (request.type === "select") request.options.forEach(({ id, label, description }, i) => {
      output.write(`  ${i + 1}. ${label}${description ? ` - ${description}` : ""}${id === request.default ? " [default]" : ""}\n`);
    });
    for (;;) {
      const answer = (await ask(request.type === "secret", request.signal)).trim();
      if (request.type === "select") {
        const wanted = answer || request.default;
        const option = request.options.find(({ id }) => id === wanted) ?? request.options[Number(answer) - 1];
        if (option) return option.id;
        output.write(`Enter a number from 1 to ${request.options.length}\n`);
      } else if (answer || request.type === "text") return answer; // Some text prompts accept a blank answer.
      else output.write("A value is required\n");
    }
  };

  const notify = (event: AuthEvent): void => {
    const text = event.type === "auth_url" ? ["", "Open this URL in your browser:", event.url, event.instructions]
      : event.type === "device_code" ? ["", `Open this URL in any browser: ${event.verificationUri}`, `Enter this code: ${event.userCode}`,
        event.expiresInSeconds ? `Waiting for approval; the code expires in ${Math.ceil(event.expiresInSeconds / 60)} min` : "Waiting for approval"]
      : event.type === "info" ? [event.message, ...(event.links ?? []).map(({ url, label }) => label ? `${label}: ${url}` : url)]
      : [event.message];
    output.write(`${text.filter((line) => line !== undefined).join("\n")}\n`);
  };
  return { interaction: { signal: cancelled.signal, prompt, notify }, close: () => lines.close() };
}

/** Sign in with ChatGPT requires one stable UUID per installation. */
function deviceId(authPath: string): string {
  const file = path.join(path.dirname(authPath), "device-id");
  try { return fs.readFileSync(file, "utf8").trim(); }
  catch (err) { if ((err as NodeJS.ErrnoException).code !== "ENOENT") throw err; }
  const id = randomUUID();
  fs.writeFileSync(file, `${id}\n`, { mode: 0o600, flag: "wx" });
  return id;
}

/** The credential change is on disk even when Pi could not update this short-lived process's own view of it. */
async function committed<T>(operation: Promise<T>): Promise<T | undefined> {
  try { return await operation; }
  catch (err) { if (!(err instanceof CredentialSynchronizationError)) throw err; }
}

export async function login(runtime: ModelRuntime, authPath: string, id: string, requested: AuthType | undefined,
  input: Parameters<typeof authTerminal>[0], output: NodeJS.WritableStream) {
  const { name, auth } = requireProvider(runtime, id);
  const type = requested ?? (auth.oauth ? "oauth" : "api_key");
  if (!(type === "oauth" ? auth.oauth : auth.apiKey?.login)) throw usage(`${name} does not support ${type} login`);
  const terminal = authTerminal(input, output);
  try {
    await committed(runtime.login(id, type, terminal.interaction, { getDeviceId: () => deviceId(authPath) }));
  } catch (err) {
    if (err instanceof CliError) throw err;
    throw new CliError("AUTH_LOGIN_FAILED", `${name} login failed: ${maskSecretText(errorMessage(err))}`);
  } finally { terminal.close(); }
  const credential = readCredentials(authPath).get(id);
  if (!credential) throw new CliError("AUTH_LOGIN_FAILED", `${name} login was not saved to ${authPath}`);
  return { ok: true, provider: id, type, authPath, expiresAt: expiry(credential) };
}

export async function auth([sub = "status", ...args]: string[], { configPath }: CommandContext): Promise<void> {
  if (sub !== "status" && sub !== "login" && sub !== "logout") throw usage(`Unknown auth subcommand: ${sub}`);
  const { values, positionals } = parseArgs({ args, allowPositionals: true, options: {
    ...(sub === "status" && { provider: { type: "string" } }),
    ...(sub === "login" && { type: { type: "string" } }),
  } as const });
  const [provider] = positionals;
  if (positionals.length !== Number(sub !== "status") || provider?.trim() === "") throw usage(`Usage: ${usages[sub]}`);
  const type = cliChoice("type", str(values.type), ["oauth", "api_key"] as const);
  const { config } = loadConfig(configPath);
  const authPath = piAuthPath(config.agent.stateDir);
  if (sub === "status") return printJson(await status(config, authPath, str(values.provider)));

  // Also rejects a corrupt file before anyone signs in.
  const removed = readCredentials(authPath).has(provider);
  if (sub === "logout" && !removed) return printJson({ ok: true, provider, removed });
  const { providers } = config.runtime;
  const runtime = await createPiModelRuntime(providers, { authPath });
  let result: object;
  try {
    if (sub === "login") {
      result = await login(runtime, authPath, provider, type, process.stdin, process.stderr);
      if (Object.hasOwn(providers, provider) && providers[provider].apiKey) {
        console.error(`Note: runtime.providers.${provider}.apiKey is set and takes precedence over this login`);
      }
    } else {
      await committed(runtime.logout(provider));
      result = { ok: true, provider, removed };
    }
  } finally { await runtime.dispose(); }
  printJson(result);
}
