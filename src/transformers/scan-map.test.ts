import {} from "bun";
import { describe, it, expect } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { scanMap } from "./scan-map";
import { last } from "./last";
import { listen } from "./listen";
import { Stream } from "../core/stream";

describe("scanMap", () => {
  it("accumulates values into a growing map", () => {
    const snapshots: any[][] = [];
    valuesSource(["a", 1], ["b", 2], ["c", 3])
      .pipe(scanMap())
      .pipe(listen((v) => snapshots.push([...v.entries()])));
    expect(snapshots).toEqual([
      [["a", 1]],
      [
        ["a", 1],
        ["b", 2],
      ],
      [
        ["a", 1],
        ["b", 2],
        ["c", 3],
      ],
    ]);
  });

  it("yields the final map via last()", () => {
    let result = new Map<any, any>();
    valuesSource(["a", 1], ["b", 2], ["c", 3])
      .pipe(scanMap())
      .pipe(last(true))
      .pipe(listen((v) => (result = v)));
    expect([...result.entries()]).toEqual([
      ["a", 1],
      ["b", 2],
      ["c", 3],
    ]);
  });

  it("yields empty map via last() on empty stream", () => {
    let result: any;
    new Stream()
      .terminate("complete")
      .pipe(scanMap())
      .pipe(last(true))
      .pipe(
        listen((v) => {
          result = v;
        }),
      );

    expect(result).toBeInstanceOf(Map);
  });
});
