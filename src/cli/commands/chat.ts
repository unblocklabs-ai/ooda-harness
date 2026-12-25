import { randomUUID } from "node:crypto";
import { thinkingLevels } from "../../config.ts";
import { loadCliConfig as loadConfig } from "../authored.ts";
import { OodaDaemon } from "../../daemon.ts";
import type { TurnResult } from "../../types.ts";
import { parseArgs, printJson, seconds, unixRequest, usage, type CommandContext } from "../context.ts";
import { socketPath } from "../host.ts";

export async function chat(args: string[], { configPath: configPathArg, json }: CommandContext): Promise<void> {
  const { values, positionals } = parseArgs({
    args, allowPositionals: true, options: {
      runner: { type: "string" }, backend: { type: "string" }, model: { type: "string" },
      session: { type: "string" }, prompt: { type: "string" }, message: { type: "string" },
      thinking: { type: "string" }, user: { type: "string" }, timeout: { type: "string" },
      new: { type: "boolean" },
    },
  });
  const prompt = values.prompt ?? values.message ?? positionals.join(" ").trim();
  if (!prompt.trim()) throw usage("Usage: ooda chat [options] <prompt> (or --message <prompt>)");
  const thinkingLevel = thinkingLevels.find((level) => level === values.thinking);
  if (values.thinking !== undefined && !thinkingLevel) throw usage(`Invalid --thinking: use ${thinkingLevels.join(", ")}`);
  const timeoutSec = seconds(values.timeout, "--timeout must be a non-negative number of seconds (0 = no timeout)");
  const { config, configPath } = loadConfig(configPathArg);
  const runner = values.runner ?? values.backend;
  const { model } = values;
  const sessionKey = values.session ?? (values.new ? `cli:${Date.now()}-${randomUUID()}` : "cli:default");
  const userId = values.user ?? process.env.USER ?? "cli";
  const remote = await unixRequest<TurnResult>(socketPath(config), "/v1/turns", {
    sessionKey, lane: "cli", prompt, userId, runner, model, thinkingLevel, timeoutSec,
  });
  const print = (result: TurnResult) => {
    if (json) printJson(result, false);
    else if (!result.noReply) process.stdout.write(result.text + (result.text.endsWith("\n") ? "" : "\n"));
  };
  if (remote) {
    if (!json) print(remote);
    // Mouth → Orchestrator over the daemon: wait for child completions, as the in-process path below does.
    const replies = config.subagents.cliOrchestration === true ? (await unixRequest<{ replies: TurnResult[] }>(
      socketPath(config), "/v1/cli/settle", { sessionId: remote.sessionId }))?.replies ?? [] : [];
    if (json) print(replies.at(-1) ?? remote);
    else for (const reply of replies) print(reply);
    return;
  }

  const replies: TurnResult[] = [];
  const daemon = new OodaDaemon(config, { configPath, localOnly: true, onCliWake: (reply) => { replies.push(reply); } });
  await daemon.start();
  try {
    const first = await daemon.engine.runTurn({
      sessionKey,
      lane: "cli",
      prompt,
      principal: { medium: "cli", userId, chatType: "direct" },
      runner,
      model,
      thinkingLevel,
      timeoutSec,
      // `--runner` / `--model` pin this call's route: no inherited runtime.fallbacks.
      ...((runner || model) && { explicitPin: true }),
    });
    if (!json) print(first);
    await daemon.subagents.settleSession(first.sessionId);
    const own = replies.filter(reply => reply.sessionId === first.sessionId);
    if (json) print(own.at(-1) ?? first);
    else for (const reply of own) print(reply);
  } finally {
    await daemon.stop();
  }
}
