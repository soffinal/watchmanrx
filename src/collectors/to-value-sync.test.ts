import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toValueSync } from "./to-value-sync";
import { EMPTY } from "../core/consts";

describe("toValueSync sink", () => {
  it("collect the first value sunchronously", () => {
    const v1 = valuesSource(1, 2, 3).pipe(toValueSync());
    const v2 = asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toValueSync());

    expect(v1).toBe(1);
    expect(v2).toEqual(EMPTY);
  });
});
