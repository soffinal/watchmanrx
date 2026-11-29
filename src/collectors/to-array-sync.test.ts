import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toArraySync } from "./to-array-sync";

describe("toArraySync sink", () => {
  it("collect values into array", () => {
    const array1 = valuesSource(1, 2, 3).pipe(toArraySync());
    const array2 = asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toArraySync());

    expect(array1).toEqual([1, 2, 3]);
    expect(array2).toEqual([]);
  });
});
