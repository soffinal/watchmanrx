import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toArray } from "./to-array";

describe("toArray sink", () => {
  it("collect values into array", async () => {
    const array1 = await valuesSource(1, 2, 3).pipe(toArray());
    const array2 = await asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toArray());
    expect(array1).toEqual([1, 2, 3]);
    expect(array2).toEqual([1, 2]);
  });
});
