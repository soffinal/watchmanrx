import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { arraySyncCollector } from "./array-sync-collector";

describe("toArraySync sink", () => {
  it("collect values into array", () => {
    const array1 = valuesSource(1, 2, 3).pipe(arraySyncCollector(2));
    const array2 = asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(arraySyncCollector());

    expect(array1).toEqual([1, 2]);
    expect(array2).toEqual([]);
  });
});
