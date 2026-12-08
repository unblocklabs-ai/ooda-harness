import { isAbsolute, relative, sep } from "node:path";

/** Lexical only: callers that follow symlinks must check the resolved paths. */
export function isPathInside(root: string, target: string, { allowRoot = true } = {}): boolean {
  const rel = relative(root, target);
  return (allowRoot || rel !== "") && !isAbsolute(rel) && rel !== ".." && !rel.startsWith(`..${sep}`);
}
