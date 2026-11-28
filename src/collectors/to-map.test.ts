import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { toMap } from "./to-map";

describe("toMap sink", () => {
  it("collect values into a Map", async () => {
    const map = await valuesSource(
      ["a", 1] as const,
      ["b", 2] as const,
      ["c", 3] as const,
    ).pipe(toMap());

    expect([...map]).toEqual([
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ]);
  });
});
