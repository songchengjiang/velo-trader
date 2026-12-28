import { assert, describe, test } from "@velo/strategy-sdk/testing";
import { momentum } from "../src/signals/momentum";

describe("momentum", () => {
  test("waits for a usable reference price", () => {
    assert.equal(momentum(undefined, 101), undefined);
    assert.equal(momentum(0, 101), undefined);
  });

  test("preserves the direction of the move", () => {
    assert.equal(momentum(100, 102), 0.02);
    assert.equal(momentum(100, 98), -0.02);
  });
});
