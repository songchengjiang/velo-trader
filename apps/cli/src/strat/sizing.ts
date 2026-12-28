/** Upper bound in base units, before venue lot-size rounding. */
export function maxSize(notionalLimit: number, price: number): number {
  const size = notionalLimit / price;
  return price > 0 && size > 0 && Number.isFinite(size) ? size : 0;
}
