import { describe, it, expect } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { min } from "./min";
import { last } from "./last";
import { listen } from "./listen";

describe("min", () => {
  it("yields running minimum after each value", () => {
    const results: number[] = [];
    valuesSource(5, 3, 4, 1, 2)
      .pipe(min())
      .pipe(listen((v) => results.push(v)));
    expect(results).toEqual([5, 3, 3, 1, 1]);
  });

  it("yields final min via last()", () => {
    let result: any;
    valuesSource(5, 3, 8, 1, 9)
      .pipe(min())
      .pipe(last())
      .pipe(listen((v) => (result = v)));
    expect(result).toBe(1);
  });

  it("handles single value", () => {
    const results: number[] = [];
    valuesSource(7)
      .pipe(min())
      .pipe(listen((v) => results.push(v)));
    expect(results).toEqual([7]);
  });
});
