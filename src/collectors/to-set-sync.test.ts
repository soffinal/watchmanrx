import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toSetSync } from "./to-set-sync";

describe("toSetSync sink", () => {
  it("collect values into a Set synchronously", () => {
    const set1 = valuesSource(1, 2, 3).pipe(toSetSync());
    const set2 = asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toSetSync());
    expect([...set1]).toEqual([1, 2, 3]);
    expect([...set2]).toEqual([]);
  });
});
