import {
  runExecWorker,
  type ExecResult,
  type ExecRpcReply,
  type ExecScriptError,
  type ExecWorkerConfig,
  type ExecWorkerData,
  type ExecWorkerMessage,
} from "@unblocklabs/ooda-sdk/exec-worker";

export type BrowserScriptError = ExecScriptError;
export type BrowserRpcReply = ExecRpcReply<BrowserScriptError>;
export type BrowserExecResult = ExecResult<BrowserScriptError>;
export type BrowserWorkerMessage = ExecWorkerMessage<BrowserScriptError>;
export type BrowserExecWorkerConfig = ExecWorkerConfig;
export type BrowserExecWorkerData = ExecWorkerData;

runExecWorker<BrowserScriptError>({
  filename: "browser_exec.js",
  policy: {
    jsonCloneArgs: true,
    jsonSanitizeLogs: true,
    functionSourceOps: ["evaluate"],
  },
});
