import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { toMapSync } from "./to-map-sync";

describe("toMapSync sink", () => {
  it("collect values into a Map synchronously", () => {
    const map = valuesSource(
      ["a", 1] as const,
      ["b", 2] as const,
      ["c", 3] as const,
    ).pipe(toMapSync());

    expect([...map]).toEqual([
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ]);
  });
});
