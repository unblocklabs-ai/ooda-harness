import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { text } from "node:stream/consumers";
import { test, type TestContext } from "node:test";
import { InMemoryCredentialStore, type AuthInteraction, type OAuthCredential } from "@earendil-works/pi-ai";
import { ModelRuntime } from "@earendil-works/pi-coding-agent";
import { doctorReport } from "../src/cli/checks.ts";
import { authTerminal, login } from "../src/cli/commands/auth.ts";
import { CliError, EXIT } from "../src/cli/errors.ts";
import { defaultConfig } from "../src/config.ts";
import { OodaDaemon } from "../src/daemon.ts";
import { createPiModelRuntime, piAuthPath } from "../src/runners/pi-runner.ts";
import type { CustomProviderConfig } from "../src/types.ts";
import { responsesServer } from "./helpers/responses-server.ts";

const HOUR = 3_600_000;
const oauth = (name: string, expires = Date.now() + HOUR): OAuthCredential =>
  ({ type: "oauth", access: `access-${name}-SECRET`, refresh: `refresh-${name}-SECRET`, expires });
const provider = (extra: Partial<CustomProviderConfig> = {}): CustomProviderConfig =>
  ({ baseUrl: "http://127.0.0.1:9", api: "openai-responses", models: [{ id: "m" }], ...extra });
const deferred = () => { let resolve = () => {}; const promise = new Promise<void>((done) => { resolve = done; }); return { promise, resolve }; };
const mode = (file: string) => statSync(file).mode & 0o777;

function home(t: TestContext, credentials?: object, runtime: object = {}) {
  const dir = mkdtempSync(join(tmpdir(), "ooda-pi-auth-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const stateDir = join(dir, "state");
  const authPath = piAuthPath(stateDir);
  const configPath = join(dir, "ooda.json");
  writeFileSync(configPath, JSON.stringify({ agent: { workspace: dir, stateDir }, runtime }));
  if (credentials) {
    mkdirSync(join(stateDir, "pi"), { recursive: true });
    writeFileSync(authPath, JSON.stringify(credentials), { mode: 0o600 });
  }
  const stored = () => JSON.parse(readFileSync(authPath, "utf8")) as Record<string, OAuthCredential>;
  const run = async (args: string[], input = "") => {
    // Ambient provider keys on the developer's machine must not change what status reports.
    const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !/_(?:API_KEY|TOKEN)$/u.test(name)));
    const child = spawn(process.execPath, ["src/cli.ts", "--config", configPath, "--json", "auth", ...args], { env });
    child.stdin.end(input);
    const [stdout, stderr, code] = await Promise.all([text(child.stdout), text(child.stderr),
      new Promise((resolve) => child.once("close", resolve))]);
    return { stdout, stderr, code };
  };
  return { dir, stateDir, authPath, configPath, stored, run };
}

test("a file-backed runtime resolves stored credentials, but an explicit configured key always wins", async (t) => {
  const { authPath, stored } = home(t, { anthropic: oauth("claude"), lb: oauth("lb"), command: { type: "api_key", key: "stored" },
    keyless: { type: "api_key", key: "stored-keyless" }, blank: { type: "api_key", key: "stored-blank" } });
  chmodSync(authPath, 0o644);
  const before = stored();
  const providers = { lb: provider({ apiKey: "explicit", authHeader: true }), command: provider({ apiKey: "!echo from-command" }),
    keyless: provider(), blank: provider({ apiKey: "   " }) };
  const key = async (runtime: ModelRuntime, id: string) => (await runtime.getAuth(id))?.auth.apiKey;

  const runtime = await createPiModelRuntime(providers, { authPath });
  assert.equal(mode(authPath), 0o600, "a loose existing file is tightened");
  assert.equal(await key(runtime, "anthropic"), "access-claude-SECRET");
  assert.equal(await key(runtime, "lb"), "explicit");
  assert.equal(await key(runtime, "command"), "from-command", "Pi's key syntax still resolves");
  assert.equal(await key(runtime, "keyless"), "stored-keyless");
  assert.equal(await key(runtime, "blank"), "stored-blank", "whitespace-only apiKey does not shadow stored credentials");
  await runtime.dispose();
  assert.deepEqual(stored(), before);

  const create = t.mock.method(ModelRuntime, "create");
  const isolated = await createPiModelRuntime(providers);
  assert.ok(create.mock.calls[0].arguments[0]?.credentials instanceof InMemoryCredentialStore);
  assert.equal(create.mock.calls[0].arguments[0]?.authPath, undefined);
  assert.deepEqual(await isolated.listCredentials(), []);
  await isolated.dispose();
});

test("a new auth.json and its directory are owner-only", async (t) => {
  const { authPath, stateDir } = home(t);
  await (await createPiModelRuntime({}, { authPath })).dispose();
  assert.equal(mode(authPath), 0o600);
  assert.equal(mode(join(stateDir, "pi")), 0o700);
});

function daemonFor(t: TestContext, dir: string, stateDir: string, providers: Record<string, CustomProviderConfig>, primary: string) {
  const cfg = defaultConfig();
  Object.assign(cfg.agent, { workspace: dir, stateDir, skillsDirs: [] });
  Object.assign(cfg.runtime, { backend: "pi", provider: primary, model: "m", thinkingLevel: "off", providers });
  const daemon = new OodaDaemon(cfg, { localOnly: true });
  t.after(() => daemon.stop());
  const turn = (sessionKey: string) => daemon.engine.runTurn({ sessionKey, prompt: "Hi",
    principal: { medium: "cli", userId: "u", chatType: "direct" } });
  return { cfg, daemon, turn };
}

test("shutdown waits for an OAuth refresh in flight, so the rotated token is saved", { timeout: 20_000 }, async (t) => {
  const { dir, stateDir, stored } = home(t, { anthropic: oauth("old", Date.now() - HOUR) });
  const { baseUrl } = await responsesServer(t, () => "ok");
  const started = deferred();
  const release = deferred();
  const realFetch = globalThis.fetch;
  t.mock.method(globalThis, "fetch", async (...args: Parameters<typeof fetch>) => {
    const url = new URL(args[0] instanceof Request ? args[0].url : args[0]);
    if (url.hostname === "127.0.0.1") return realFetch(...args);
    started.resolve();
    await release.promise;
    return Response.json({ access_token: "access-new", refresh_token: "refresh-new", expires_in: 3600 });
  });
  const { daemon, turn } = daemonFor(t, dir, stateDir, { anthropic: provider({ baseUrl }) }, "anthropic");
  await daemon.start();
  const running = turn("cli:refresh").catch(() => undefined);
  await started.promise;
  let stopped = false;
  const stopping = daemon.stop().then(() => { stopped = true; });
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal(stopped, false);
  release.resolve();
  await Promise.all([stopping, running]);
  assert.deepEqual([stored().anthropic.access, stored().anthropic.refresh], ["access-new", "refresh-new"]);
});

test("turns share one runtime; a config change disposes the old one only once its last turn ends", { timeout: 20_000 }, async (t) => {
  const { dir, stateDir } = home(t, { a: { type: "api_key", key: "stored-a" } });
  const hold = deferred();
  const entered = deferred();
  const keys: (string | undefined)[] = [];
  let request = 0;
  const { baseUrl } = await responsesServer(t, async (_body, { authorization }) => {
    keys.push(authorization);
    if (++request === 2) { entered.resolve(); await hold.promise; }
    return "ok";
  });
  const create = t.mock.method(ModelRuntime, "create");
  const dispose = t.mock.method(ModelRuntime.prototype, "dispose");
  const { cfg, daemon, turn } = daemonFor(t, dir, stateDir, { a: provider({ baseUrl }) }, "a");
  await daemon.start();
  await turn("cli:one");
  const held = turn("cli:held");
  await entered.promise;
  assert.equal(create.mock.callCount(), 1);

  cfg.runtime = { ...cfg.runtime, providers: { a: provider({ baseUrl, apiKey: "explicit-a" }) } };
  await turn("cli:two");
  assert.equal(create.mock.callCount(), 2);
  assert.equal(dispose.mock.callCount(), 0, "the held turn still uses the first runtime");
  hold.resolve();
  assert.equal((await held).text, "ok");
  assert.deepEqual(dispose.mock.calls.map((call) => call.this), [await create.mock.calls[0].result]);
  await daemon.stop();
  assert.deepEqual(dispose.mock.calls.map((call) => call.this), [await create.mock.calls[0].result, await create.mock.calls[1].result]);
  assert.deepEqual(keys, ["Bearer stored-a", "Bearer stored-a", "Bearer explicit-a"]);
});

test("ooda auth status reports metadata only, and never writes, refreshes or leaks a secret", async (t) => {
  const { run, authPath, stateDir } = home(t, { anthropic: oauth("claude", Date.now() - HOUR), openrouter: oauth("router", Number.MAX_SAFE_INTEGER),
    groq: { type: "api_key", key: "gsk-SECRET" }, lb: oauth("lb") }, { provider: "lb", model: "m", providers: { lb: provider({ apiKey: "configured-SECRET" }) } });
  const before = readFileSync(authPath, "utf8");
  const { stdout, stderr, code } = await run(["status", "--provider", "groq"]);
  assert.equal(code, EXIT.OK, stderr);
  assert.doesNotMatch(stdout + stderr, /SECRET/);
  const report = JSON.parse(stdout);
  assert.equal(report.authPath, authPath);
  const [anthropic, openrouter, groq] = report.credentials;
  assert.deepEqual([anthropic.provider, anthropic.type, anthropic.expired], ["anthropic", "oauth", true]);
  assert.ok(Date.parse(anthropic.expiresAt) < Date.now());
  assert.deepEqual(openrouter, { provider: "openrouter", type: "oauth", expired: false }, "a never-expiring credential has no date");
  assert.deepEqual(groq, { provider: "groq", type: "api_key" });
  const entry = (id: string) => report.providers.find((item: { provider: string }) => item.provider === id);
  assert.equal(report.primary, "lb");
  assert.deepEqual([entry("lb").type, entry("lb").source], ["api_key", "configured API key"], "the configured key is what runs");
  assert.deepEqual([entry("anthropic").configured, entry("anthropic").source], [true, "OAuth"]);
  assert.equal(entry("groq").configured, true);
  assert.deepEqual([entry("google-ai-ultra").oauthSupported, entry("google-ai-ultra").configured], [true, false]);
  assert.equal(readFileSync(authPath, "utf8"), before);
  assert.equal(existsSync(`${stateDir}/pi/auth.json.lock`), false);

  const unknown = await run(["status", "--provider", "nope"]);
  assert.equal(unknown.code, EXIT.USAGE);
  assert.match(unknown.stderr, /Unknown Pi provider: nope \(OAuth providers: .*anthropic/);
  writeFileSync(authPath, "   \n");
  assert.deepEqual(JSON.parse((await run(["status"])).stdout).credentials, [], "empty auth.json is treated like {}");
  writeFileSync(authPath, "sk-ant-SECRET not json");
  const corrupt = await run(["status"]);
  assert.equal(JSON.parse(corrupt.stderr).error.code, "INVALID_AUTH_FILE");
  assert.doesNotMatch(corrupt.stdout + corrupt.stderr, /SECRET/);
});

test("ooda auth status on a fresh install creates nothing", async (t) => {
  const { run, stateDir } = home(t);
  assert.deepEqual(JSON.parse((await run(["status"])).stdout).credentials, []);
  assert.equal(existsSync(stateDir), false);
});

test("ooda auth login and logout round-trip an API key piped on stdin", async (t) => {
  const { run, authPath, stored } = home(t, { anthropic: oauth("claude") });
  const done = await run(["login", "groq", "--type", "api_key"], "gsk-SECRET\n");
  assert.equal(done.code, EXIT.OK, done.stderr);
  assert.deepEqual(JSON.parse(done.stdout), { ok: true, provider: "groq", type: "api_key", authPath });
  assert.doesNotMatch(done.stdout + done.stderr, /SECRET/);
  assert.deepEqual(stored().groq, { type: "api_key", key: "gsk-SECRET" });
  assert.equal(mode(authPath), 0o600);

  const eof = await run(["login", "groq"]);
  assert.deepEqual([eof.code, eof.stdout, JSON.parse(eof.stderr.trim().split("\n").at(-1)!).error.code], [EXIT.ERROR, "", "AUTH_INPUT_CLOSED"]);
  assert.equal((await run(["login", "groq", "--type", "oauth"])).code, EXIT.USAGE);
  assert.equal((await run(["login"])).code, EXIT.USAGE);

  assert.deepEqual(JSON.parse((await run(["logout", "groq"])).stdout), { ok: true, provider: "groq", removed: true });
  assert.deepEqual(Object.keys(stored()), ["anthropic"], "other credentials are kept");
  assert.deepEqual(JSON.parse((await run(["logout", "groq"])).stdout), { ok: true, provider: "groq", removed: false });
});

const collect = (stream: PassThrough) => { let all = ""; stream.on("data", (chunk) => { all += chunk; }); return () => all; };

test("OAuth login defaults to OAuth, shows its steps on stderr and saves an owner-only credential", async (t) => {
  const { authPath, stored } = home(t);
  const runtime = await createPiModelRuntime({}, { authPath });
  t.after(() => runtime.dispose());
  const credential = oauth("fake");
  let pasted: string[] = [];
  const base = runtime.getProvider("anthropic")!;
  runtime.registerNativeProvider({ ...base, id: "fake", name: "Fake", auth: { oauth: {
    name: "Fake", refresh: async (current) => current, toAuth: async ({ access }) => ({ apiKey: access }),
    async login({ prompt, notify }) {
      const method = await prompt({ type: "select", message: "How?", options: [{ id: "browser", label: "Browser" }, { id: "code", label: "Code" }], default: "browser" });
      notify({ type: "auth_url", url: "https://example.test/authorize", instructions: "Then paste the code" });
      notify({ type: "device_code", userCode: "ABCD-1234", verificationUri: "https://example.test/device", expiresInSeconds: 900 });
      pasted = [method, await prompt({ type: "manual_code", message: "Paste the code" })];
      return credential;
    },
  } } });
  const input = new PassThrough();
  const output = new PassThrough();
  const shown = collect(output);
  input.end("9\n2\n\n the-code \n"); // An invalid choice and a blank code are asked again.
  assert.deepEqual(await login(runtime, authPath, "fake", undefined, input, output),
    { ok: true, provider: "fake", type: "oauth", authPath, expiresAt: new Date(credential.expires).toISOString() });
  assert.deepEqual(pasted, ["code", "the-code"]);
  assert.deepEqual(stored().fake, credential);
  assert.equal(mode(authPath), 0o600);
  for (const text of ["1. Browser [default]", "https://example.test/authorize", "Then paste the code", "ABCD-1234", "https://example.test/device"]) {
    assert.ok(shown().includes(text), text);
  }
  assert.doesNotMatch(shown(), /SECRET/);
});

test("login prompts: a finished callback withdraws one, a terminal hides secrets, and Ctrl-C cancels", async () => {
  const open = (tty = false) => {
    const input = Object.assign(new PassThrough(), { isTTY: tty, setRawMode: () => {} });
    const output = new PassThrough();
    const terminal = authTerminal(input, output);
    return { input, shown: collect(output), ...terminal, prompt: (request: Parameters<AuthInteraction["prompt"]>[0]) => terminal.interaction.prompt(request) };
  };
  const piped = open();
  const callback = new AbortController();
  const withdrawn = piped.prompt({ type: "manual_code", message: "Paste", signal: callback.signal });
  callback.abort(new Error("callback won"));
  await assert.rejects(withdrawn, /callback won/);
  const closed = piped.prompt({ type: "secret", message: "Key" });
  piped.input.end();
  await assert.rejects(closed, (err) => err instanceof CliError && err.code === "AUTH_INPUT_CLOSED");

  const tty = open(true);
  const secret = tty.prompt({ type: "secret", message: "Key" });
  tty.input.write("hidden-SECRET\r");
  assert.equal(await secret, "hidden-SECRET");
  assert.doesNotMatch(tty.shown(), /SECRET/);
  const cancelled = tty.prompt({ type: "text", message: "Domain" });
  tty.input.write("\u0003");
  await assert.rejects(cancelled, (err) => err instanceof CliError && err.code === "AUTH_CANCELLED");
  assert.equal(tty.interaction.signal?.aborted, true, "a login waiting without a prompt stops too");
  tty.close();
});

test("doctor accepts a stored credential for a fallback without a configured key", { timeout: 30_000 }, async (t) => {
  const providers = { gated: provider({ authHeader: true }), empty: provider({ apiKey: "" }) };
  const fallbacks = Object.keys(providers).map((id) => ({ runner: "pi", provider: id, model: "m" }));
  const fallbackCheck = async (credentials: object) => {
    const { configPath } = home(t, credentials, { providers, fallbacks });
    return (await doctorReport(configPath, true)).checks.find(({ id }) => id === "runtime-fallbacks");
  };
  assert.equal((await fallbackCheck({ gated: oauth("gated") }))?.detail.split("\n").length, 1);
  assert.equal((await fallbackCheck({ gated: oauth("gated"), empty: { type: "api_key", key: "k" } }))?.status, "pass");
});
