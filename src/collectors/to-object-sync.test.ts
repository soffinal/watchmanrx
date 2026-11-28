import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { toObjectSync } from "./to-object-sync";

describe("toObjectSync sink", () => {
  it("collect values into an object", () => {
    const obj = valuesSource(
      ["a", 1] as const,
      ["b", 2] as const,
      ["c", 3] as const,
    ).pipe(toObjectSync());

    expect([...Object.entries(obj)]).toEqual([
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ]);
  });
});
