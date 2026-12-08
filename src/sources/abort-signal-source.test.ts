import {} from "bun";
import { describe, it, expect, mock } from "bun:test";
import { abortSignalSource } from "./abort-signal-source";
import { listen } from "../transformers/listen";

describe("abortSignalSource", () => {
  it("yield when abort signal abort", () => {
    const controller = new AbortController();
    const fn = mock(() => {});
    abortSignalSource(controller.signal).pipe(listen(fn));
    controller.abort();
    expect(fn).toHaveBeenCalled();
  });

  it("yield immediately when abort signal is already abort", () => {
    const controller = new AbortController();
    const fn = mock(() => {});
    controller.abort();
    abortSignalSource(controller.signal).pipe(listen(fn));
    expect(fn).toHaveBeenCalled();
  });
});
