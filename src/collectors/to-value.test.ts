import {} from "bun";
import { describe, expect, it } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { asyncGeneratorSource } from "../sources/async-generator-source";
import { toValue } from "./to-value";

describe("toValue sink", () => {
  it("collect the first value", async () => {
    const v1 = await valuesSource(1, 2, 3).pipe(toValue());
    const v2 = await asyncGeneratorSource(async function* () {
      yield 1;
      yield 2;
    }).pipe(toValue());
    expect(v1).toBe(1);
    expect(v2).toEqual(1);
  });
});
