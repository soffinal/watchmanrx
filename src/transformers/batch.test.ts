import {} from "bun";
import { describe, it, expect } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { batch } from "./batch";
import { listen } from "./listen";

describe("batch", () => {
  it("collects values into arrays of given size", () => {
    const results: number[][] = [];
    valuesSource(1, 2, 3, 4)
      .pipe(batch(2))
      .pipe(
        listen((v) => {
          results.push(v);
        }),
      );

    expect(results).toEqual([
      [1, 2],
      [3, 4],
    ]);
  });

  it("yields partial batch on completion", () => {
    const results: number[][] = [];
    valuesSource(1, 2, 3, 4, 5)
      .pipe(batch(2))
      .pipe(listen((v) => results.push(v)));
    expect(results).toEqual([[1, 2], [3, 4], [5]]);
  });

  it("yields single batch when size >= stream length", () => {
    const results: number[][] = [];
    valuesSource(1, 2, 3)
      .pipe(batch(10))
      .pipe(listen((v) => results.push(v)));
    expect(results).toEqual([[1, 2, 3]]);
  });

  it("yields one value per batch when size is 1", () => {
    const results: number[][] = [];
    valuesSource(1, 2, 3)
      .pipe(batch(1))
      .pipe(listen((v) => results.push(v)));
    expect(results).toEqual([[1], [2], [3]]);
  });
});
