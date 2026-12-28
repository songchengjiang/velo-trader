/** Fractional change relative to the previous quote midpoint. */
export function momentum(previous: number | undefined, current: number) {
  if (previous === undefined || previous <= 0) return undefined;
  return (current - previous) / previous;
}
