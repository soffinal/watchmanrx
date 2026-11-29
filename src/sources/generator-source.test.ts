import { describe, it, expect } from "bun:test";
import { generatorSource } from "./generator-source";
import { listen } from "../transformers/listen";

describe("generatorSource", () => {
  it("yields values yielded by the generator", () => {
    const results: number[] = [];
    generatorSource(function* () {
      yield 1;
      yield 2;
      yield 3;
    }).pipe(listen((v) => results.push(v)));
    expect(results).toEqual([1, 2, 3]);
  });

  it("creates a new generator per consumer", () => {
    const r1: number[] = [];
    const r2: number[] = [];
    const source = generatorSource(function* () {
      yield 1;
      yield 2;
    });
    source.pipe(listen((v) => r1.push(v)));
    source.pipe(listen((v) => r2.push(v)));
    expect(r1).toEqual([1, 2]);
    expect(r2).toEqual([1, 2]);
  });

  it("completes when generator is done", () => {
    let status: string | undefined;
    generatorSource(function* () {
      yield 1;
    })
      .consume((self, v) => self.next(), {
        terminate: (_, r) => (status = r),
      })
      .next();
    expect(status).toBe("complete");
  });

  it("yields nothing for empty generator", () => {
    const results: number[] = [];
    generatorSource<number>(function* () {}).pipe(
      listen((v) => results.push(v)),
    );
    expect(results).toEqual([]);
  });
});
