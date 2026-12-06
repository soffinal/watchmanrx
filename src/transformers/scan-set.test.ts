import {} from "bun";
import { describe, it, expect } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { scanSet } from "./scan-set";
import { last } from "./last";
import { listen } from "./listen";
import { Stream } from "../core/stream";
import { EMPTY } from "../core/consts";

describe("scanArray", () => {
  it("accumulates values into a growing set", () => {
    const snapshots: number[][] = [];
    valuesSource(1, 2, 3)
      .pipe(scanSet())
      .pipe(listen((v) => snapshots.push([...v])));
    expect(snapshots).toEqual([[1], [1, 2], [1, 2, 3]]);
  });

  it("yields the final set via last()", () => {
    let result: any;
    valuesSource(1, 2, 3)
      .pipe(scanSet())
      .pipe(last())
      .pipe(listen((v) => (result = v)));
    expect([...result]).toEqual([1, 2, 3]);
  });

  it("yields EMPTY via last() on empty stream", () => {
    let result: any;
    new Stream()
      .terminate("complete")
      .pipe(scanSet())
      .pipe(last())
      .pipe(
        listen((v) => {
          result = v;
        }),
      );

    expect(result).toEqual(EMPTY);
  });
});
