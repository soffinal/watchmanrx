import {} from "bun";
import { describe, it, expect, mock } from "bun:test";
import { Consumer } from "./consumer";
import { Stream } from "./stream";

describe("Consumer", () => {
  describe("credit system", () => {
    it("does not process values without credit", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
        self.next();
      });
      consumer["_push"](1);
      consumer["_push"](2);
      expect(results).toEqual([]);
    });

    it("processes value immediately when credit is available", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
        self.next();
      });
      consumer.next();
      consumer["_push"](1);
      expect(results).toEqual([1]);
    });

    it("queues values and drains in order when credit is granted", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
        self.next();
      });
      consumer["_push"](1);
      consumer["_push"](2);
      consumer["_push"](3);
      consumer.next();
      expect(results).toEqual([1, 2, 3]);
    });

    it("tracks credit count correctly", () => {
      const consumer = new Consumer((self, v) => {});
      consumer.next();
      consumer.next();
      expect(consumer.credit).toBe(2);
      consumer["_push"](1);
      expect(consumer.credit).toBe(1);
    });
  });

  describe("status lifecycle", () => {
    it("starts as active", () => {
      const consumer = new Consumer(() => {});
      expect(consumer.status).toBe("active");
    });

    it("abort terminates immediately and clears queue", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
        self.next();
      });
      consumer["_push"](1);
      consumer["_push"](2);
      consumer.terminate("abort");
      expect(consumer.status).toBe("abort");
      expect(consumer["_queue"]).toEqual(undefined);
    });

    it("complete drains queue before terminating", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
      });
      consumer["_push"](1);
      consumer["_push"](2);
      consumer.terminate("complete");
      expect(consumer.status).toBe("drain");
      consumer.next();
      consumer.next();

      expect(consumer.status).toBe("complete");
      expect(results).toEqual([1, 2]);
    });

    it("push is no-op after termination", () => {
      const results: number[] = [];
      const consumer = new Consumer((self, v) => {
        results.push(v);
        self.next();
      });
      consumer.next();
      consumer.terminate("abort");
      consumer["_push"](99);
      expect(results).toEqual([]);
    });

    it("next is no-op after termination", () => {
      const consumer = new Consumer(() => {});
      consumer.terminate("abort");
      expect(() => consumer.next()).not.toThrow();
      expect(consumer.credit).toBe(0);
    });
  });

  describe("options", () => {
    it("calls init on construction and cleanup on termination", () => {
      const cleanup = mock((reason: string) => {});
      const consumer = new Consumer((self) => self.next(), {
        init: () => cleanup,
      });
      consumer.terminate("complete");
      expect(cleanup).toHaveBeenCalledWith("complete");
    });

    it("calls next option when credit is granted with empty queue", () => {
      const onNext = mock(() => {});
      const consumer = new Consumer((self) => self.next(), {
        next: onNext,
      });
      consumer.next();
      expect(onNext).toHaveBeenCalled();
    });

    it("calls terminate option on termination", () => {
      const onTerminate = mock(() => {});
      const consumer = new Consumer((self) => self.next(), {
        terminate: onTerminate,
      });
      consumer.terminate("complete");
      expect(onTerminate).toHaveBeenCalledWith(consumer, "complete");
    });

    it("calls drain option when complete is called with queued values", () => {
      const onDrain = mock(() => {});
      const consumer = new Consumer((self, v) => self.next(), {
        drain: onDrain,
      });
      consumer["_push"](1);
      consumer.terminate("complete");
      expect(onDrain).toHaveBeenCalled();
    });
  });

  describe("Symbol.dispose/asyncDipose", () => {
    it("terminates with abort via using keyword pattern", () => {
      const consumer = new Consumer(() => {});
      consumer[Symbol.dispose]();
      expect(consumer.status).toBe("abort");
    });
    it("terminates with complete via await using keyword pattern", async () => {
      const consumer = new Consumer(() => {});
      await consumer[Symbol.asyncDispose]();
      expect(consumer.status).toBe("complete");
    });
  });
});
