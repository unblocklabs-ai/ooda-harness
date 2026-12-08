import fs from "node:fs";

/** Validate and read the same descriptor, including when a sync replaces the file by rename. */
export function readAuthorityFile(file: string, label: string, warnings: string[],
  { optional, noFollow = false }: { optional: boolean; noFollow?: boolean },
): string | undefined {
  let fd: number;
  try {
    fd = fs.openSync(file, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK | (noFollow ? fs.constants.O_NOFOLLOW : 0));
  } catch (err) {
    if (optional && (err as NodeJS.ErrnoException).code === "ENOENT") return;
    throw new Error(`Cannot open ${label}: ${file}`, { cause: err });
  }
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || (process.getuid && stat.uid !== process.getuid()) || (stat.mode & 0o022) !== 0) {
      throw new Error(`Insecure ${label}: ${file}; must be a regular file owned by the daemon user and not group/world-writable`);
    }
    if ((stat.mode & 0o777) !== 0o600) warnings.push(`${label[0].toUpperCase()}${label.slice(1)} ${file}: recommend chmod 0600`);
    return fs.readFileSync(fd, "utf8");
  } finally { fs.closeSync(fd); }
}

export function readAuthorityJson(file: string, label: string, warnings: string[], options: { optional: boolean; noFollow?: boolean }): unknown {
  const data = readAuthorityFile(file, label, warnings, options);
  if (data === undefined) return;
  try { return JSON.parse(data) as unknown; }
  catch { throw new Error(`Invalid JSON in ${label}: ${file}`); }
}
