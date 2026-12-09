/** Leaf value coercions shared by config parsing, drivers, and tool argument handling. */

/** A non-empty string, else undefined. */
export function str(value: unknown): string | undefined {
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

export function num(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

export function bool(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

/** A finite number >= 1, truncated. */
export function posInt(value: unknown): number | undefined {
  const n = num(value);
  return n !== undefined && n >= 1 ? Math.trunc(n) : undefined;
}

/** A finite number >= 0, truncated. Positive fractions < 1 are rejected instead of truncating to 0 (unlimited). */
export function nonNegInt(value: unknown): number | undefined {
  const n = num(value);
  if (n === undefined || n < 0 || (n > 0 && n < 1)) return undefined;
  return Math.trunc(n);
}
