import type { LogicalBounds } from "./geometry.ts";

/** Structured desktop-automation error shared by the Peekaboo and Screen Sharing (VNC) transports. */
export class PeekabooError extends Error {
  readonly code?: string;
  readonly exitCode?: number | null;
  readonly retrySafe?: boolean;
  readonly mutationDispatched?: boolean;

  constructor(
    message: string,
    info: { code?: string; exitCode?: number | null; retrySafe?: boolean; mutationDispatched?: boolean } = {},
  ) {
    super(message);
    this.name = "PeekabooError";
    this.code = info.code;
    this.exitCode = info.exitCode;
    this.retrySafe = info.retrySafe;
    this.mutationDispatched = info.mutationDispatched;
  }
}

export function vncDisabledError(): PeekabooError {
  return new PeekabooError("Screen Sharing (vnc) transport is not enabled; set vnc.enabled in the ooda-macos config", {
    code: "VNC_DISABLED", retrySafe: false, mutationDispatched: false,
  });
}

interface WindowObservation {
  app?: string;
  pid?: number;
  windowId: number | null;
  bounds: LogicalBounds | null;
}

export class WindowFrameError extends PeekabooError {
  readonly detail: { dispatched: false; previous: WindowObservation; current: WindowObservation };

  constructor(frameId: string, code: "WINDOW_CHANGED" | "WINDOW_MOVED" | "WINDOW_UNVERIFIABLE", previous: WindowObservation, current: WindowObservation) {
    const problem = code === "WINDOW_UNVERIFIABLE" ? "has no verifiable window ID"
      : code === "WINDOW_MOVED" ? "moved or resized" : "changed or could not be verified";
    super(`Window target for frame ${frameId} ${problem}; recapture or use mode: 'screen'.`, {
      code, retrySafe: true, mutationDispatched: false,
    });
    this.detail = { dispatched: false, previous, current };
  }
}
