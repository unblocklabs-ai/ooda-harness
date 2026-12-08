export const orchestratorTools = {
  spawn: "spawn_orchestrator",
  status: "orchestrator_status",
  message: "message_orchestrator",
  terminate: "terminate_orchestrator",
  resolve: "resolve_orchestrator",
} as const;

export const orchestratorLifecycleTools: ReadonlySet<string> = new Set(Object.values(orchestratorTools));
