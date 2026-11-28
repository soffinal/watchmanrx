import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { toObject } from "./to-object";

describe("toObject sink", () => {
  it("collect values into an object", async () => {
    const obj = await valuesSource(
      ["a", 1] as const,
      ["b", 2] as const,
      ["c", 3] as const,
    ).pipe(toObject());

    expect([...Object.entries(obj)]).toEqual([
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ]);
  });
});
