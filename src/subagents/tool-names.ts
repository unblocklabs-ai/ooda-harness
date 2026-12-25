export const orchestratorTools = {
  spawn: "spawn_orchestrator",
  status: "orchestrator_status",
  message: "message_orchestrator",
  terminate: "terminate_orchestrator",
  resolve: "resolve_orchestrator",
} as const;

/** Retired lifecycle names and the tool that replaced each. They stay registered and callable as thin aliases. */
export const lifecycleAliases: Readonly<Record<string, string>> = {
  ...Object.fromEntries(Object.values(orchestratorTools).map((name) => [name, "objectives"])),
  sessions_spawn: "subagents", report_progress: "report", report_outcome: "report",
};

/** The aliases a runner should not present to the model: those whose replacement the run also has. */
export function redundantLifecycleAliases(names: Iterable<string>): Set<string> {
  const granted = new Set(names);
  return new Set(Object.keys(lifecycleAliases).filter((name) => granted.has(name) && granted.has(lifecycleAliases[name])));
}

export const orchestratorLifecycleTools: ReadonlySet<string> = new Set(Object.values(orchestratorTools));
