/** Type declarations only. The strategy test runner supplies the implementation. */
import type { StrategyModule } from "./index";

export declare function describe(name: string, body: () => void): void;
export declare function test(name: string, body: () => void): void;

export declare const assert: {
  ok(value: unknown, message?: string): void;
  equal(actual: unknown, expected: unknown, message?: string): void;
  deepEqual(actual: unknown, expected: unknown, message?: string): void;
  throws(body: () => void, pattern?: RegExp): void;
  approxEqual(actual: number, expected: number, tolerance: number): void;
};

export declare function createTestHarness<P extends Record<string, unknown>>(
  strategy: StrategyModule<P>,
  options: ({ instrument: string } | { roles: Record<string, string> }) & {
    barInterval?: string;
    params?: Partial<P>;
    fixtures?: Record<string, unknown>;
  },
): {
  start(): void;
  stop(): void;
  readonly trades: readonly { kind: string; side?: string }[];
  setBook(book: { bids: number[][]; asks: number[][]; ts_ms: number }): void;
  emitBar(bar: { open: number; high: number; low: number; close: number; volume: number; ts_ms: number }): void;
};
