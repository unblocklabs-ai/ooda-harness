export interface LogicalBounds {
  x: number;
  y: number;
  width: number;
  height: number;
}

export function isLogicalBounds(rect: Record<keyof LogicalBounds, unknown>): rect is LogicalBounds {
  const { x, y, width, height } = rect;
  return [x, y, width, height].every(Number.isFinite)
    && typeof width === "number" && width > 0 && typeof height === "number" && height > 0;
}
