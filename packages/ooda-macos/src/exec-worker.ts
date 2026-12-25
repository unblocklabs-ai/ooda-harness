import {
  runExecWorker,
  type ExecResult as SdkExecResult,
  type ExecRpcReply,
  type ExecScriptError,
  type ExecWorkerData as SdkExecWorkerData,
  type ExecWorkerMessage,
} from "@unblocklabs/ooda-sdk/exec-worker";
import { startDeadline } from "./deadline.ts";
import type { WindowFrameError } from "./errors.ts";

export interface ScriptError extends ExecScriptError, Partial<WindowFrameError["detail"]> {}
export type RpcReply = ExecRpcReply<ScriptError>;
export type ExecResult = SdkExecResult<ScriptError>;
export type WorkerMessage = ExecWorkerMessage<ScriptError>;
export type ExecWorkerData = SdkExecWorkerData;

runExecWorker<ScriptError>({
  filename: "macos_exec.js",
  startDeadline,
  policy: {
    jsonCloneArgs: false,
    jsonSanitizeLogs: false,
  },
});
