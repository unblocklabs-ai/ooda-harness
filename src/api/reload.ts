export const reloadIpc = { method: "POST", path: "/v1/reload", body: {}, timeoutMs: 5_000 } as const;

export type ReloadResult = { reloaded: string[]; restartRequired: string[]; failedPlugins: string[] };
export type ReloadResponse = ReloadResult & { ok: true };
