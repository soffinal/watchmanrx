import {} from "bun";
import { describe, it, expect } from "bun:test";
import { valuesSource } from "../sources/values-source";
import { scanObject } from "./scan-object";
import { last } from "./last";
import { listen } from "./listen";
import { Stream } from "../core/stream";

describe("scanObject", () => {
  it("accumulates values into a growing object", () => {
    const snapshots: {}[] = [];
    valuesSource(["a", 1], ["b", 2], ["c", 3])
      .pipe(scanObject())
      .pipe(listen((v) => snapshots.push({ ...v })));
    expect(snapshots).toEqual([{ a: 1 }, { a: 1, b: 2 }, { a: 1, b: 2, c: 3 }]);
  });

  it("yields the final object via last()", () => {
    let result: any;
    valuesSource(["a", 1], ["b", 2], ["c", 3])
      .pipe(scanObject())
      .pipe(last(true))
      .pipe(listen((v) => (result = v)));
    expect(result).toEqual({ a: 1, b: 2, c: 3 });
  });

  it("yields empty object via last() on empty stream", () => {
    let result: any;
    new Stream()
      .terminate("complete")
      .pipe(scanObject())
      .pipe(last())
      .pipe(
        listen((v) => {
          result = v;
        }),
      );

    expect(result).toBeTypeOf("object");
  });
});
