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
