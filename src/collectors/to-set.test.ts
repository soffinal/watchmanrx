import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toSet } from "./to-set";

describe("toSet sink", () => {
  it("collect values into a Set", async () => {
    const set1 = await valuesSource(1, 2, 3).pipe(toSet());
    const set2 = await asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toSet());
    expect([...set1]).toEqual([1, 2, 3]);
    expect([...set2]).toEqual([1, 2]);
  });
});
