import type { Empty, TerminateReason } from "./types";
import { EMPTY, EMPTY_FUNCTION, EMPTY_THIS_FUNCTION } from "./consts";
import { DefaultQueue } from "./default-queue";
import { Queue } from "./queue";
import { Stream } from "./stream";
import { Source } from "./source";

/**
 * The fundamental unit of consumption in the stream engine.
 *
 * A `Consumer` receives values one at a time and controls its own throughput
 * via an explicit **credit system**. It only processes a value when it has
 * available credit (granted by calling {@link next}).
 *
 * Values pushed without available credit are queued and drained in order
 * as credit is granted.
 *
 * @template VALUE The type of values this consumer handles.
 *
 * @example
 * const consumer = new Consumer<number>((self, value) => {
 *   console.log(value);
 *   self.next(); // grant credit for the next value
 * });
 * consumer.next(); // grant initial credit
 * consumer.push(1);
 * consumer.push(2);
 */
export class Consumer<VALUE> implements Disposable, AsyncDisposable {
  /** The number of instances (used for default names) */
  private static _refCount = -1;
  /**Consumer name useful for tracing and targeting */
  private _name: string;
  /** The current handler function. Replaced with a no-op after termination. */
  private _handler: Consumer.Handler<VALUE>;
  /** Consumer options including queue factory, lifecycle hooks, and credit callbacks. */
  private _options: Consumer.Options<VALUE>;
  private _events: Consumer.Events<VALUE>;
  /** Current lifecycle status of this consumer. */
  private _status: Consumer.Status;
  /** Internal queue for values received without available credit. */
  private _queue?: Queue<VALUE>;
  /** Number of available credits (pending `next()` calls). */
  private _credit: number;

  /** Optional cleanup function returned by the `init` option. */
  private _initCleanup?: Consumer.InitCleanup;

  private _inProcessValue: VALUE | Empty;

  constructor(
    handler: Consumer.Handler<VALUE>,
    options?: Consumer.Options<VALUE>,
  ) {
    Consumer._refCount++;
    if (Consumer._refCount === Number.MAX_SAFE_INTEGER) Consumer._refCount = 1;

    this._name = `${options?.name ?? "consumer"}_${Consumer._refCount}`;
    this._handler = handler;
    this._options = options ?? {};
    this._events = {};
    this._status = "active";
    this._queue = undefined;
    this._credit = 0;

    this._initCleanup = this._options?.init?.(this);
    this._inProcessValue = EMPTY;
  }

  /** Terminates the consumer with `"complete"` when used with `await using` keyword. */
  async [Symbol.asyncDispose]() {
    await new Promise<void>((resolve) => {
      const terminate = this._options.terminate;
      this.setOption("terminate", (c, r) => {
        resolve();
        terminate?.(c, r);
      });
      this.terminate("complete");
    });
  }
  /** Terminates the consumer with `"abort"` when used with `using` keyword. */
  [Symbol.dispose]() {
    this.terminate("abort");
  }
  get name(): string {
    return this._name;
  }
  get handler(): Consumer.Handler<VALUE> {
    return this._handler;
  }
  set handler(handler: Consumer.Handler<VALUE>) {
    this._handler = handler;
  }
  get options(): Consumer.Options<VALUE> {
    return this._options;
  }
  set options(options: Omit<Consumer.Options<VALUE>, "queueFactory" | "init">) {
    this._options = options;
  }
  getOption<NAME extends keyof Consumer.Options<VALUE>>(
    name: NAME,
  ): Consumer.Options<VALUE>[NAME] {
    return this._options[name];
  }
  setOption<
    NAME extends keyof Omit<Consumer.Options<VALUE>, "queueFactory" | "init">,
  >(
    name: NAME,
    value: Omit<Consumer.Options<VALUE>, "queueFactory" | "init">[NAME],
  ) {
    this._options[name] = value;
  }
  get status(): Consumer.Status {
    return this._status;
  }
  /** The queue fallback when consumer is slower */
  get queue(): Queue<VALUE> | undefined {
    return this._queue;
  }
  /** This is the backbone of this library
   * Pushing a value to a consumer with positive credit will trigger it's handler immediately.
   * granting credit using `.next()` with none empty queue will trigger it's handler immediately with the dequeued value.
   */
  get credit(): number {
    return this._credit;
  }
  /** The value currently used by the handler */
  get inProcessValue(): VALUE | typeof EMPTY {
    return this._inProcessValue;
  }
  /** Yields value when consumer receive it */
  get $push(): Source<VALUE> {
    return Source.from(
      (this._events.$push ??= new Stream<VALUE>({
        lastConsumerLeft: () => (this._events.$push = undefined),
      })),
    );
  }
  /** Yields value when it consumer start consume it */
  get $beforeConsuming(): Source<VALUE> {
    return Source.from(
      (this._events.$beforeConsuming ??= new Stream<VALUE>({
        lastConsumerLeft: () => (this._events.$beforeConsuming = undefined),
      })),
    );
  }
  /** Yields value when consumer finish consume it */
  get $afterConsuming(): Source<VALUE> {
    return Source.from(
      (this._events.$afterConsuming ??= new Stream<VALUE>({
        lastConsumerLeft: () => (this._events.$afterConsuming = undefined),
      })),
    );
  }
  /** Yields undefined when consumer is ready for next value
   * in this case the {@link Queue} is exhausted
   */
  get $next(): Source<void> {
    return Source.from(
      (this._events.$next ??= new Stream<void>({
        lastConsumerLeft: () => (this._events.$next = undefined),
      })),
    );
  }
  /** Yields undefined when consumer switch to drain mode  */
  get $drain(): Source<void> {
    return Source.from(
      (this._events.$drain ??= new Stream<void>({
        lastConsumerLeft: () => (this._events.$drain = undefined),
      })),
    );
  }
  /**
   * Yields the {@link TerminateReason} when the consumer terminates.
   * Late {@link Consumer}s created receive the reason immediately if already terminated.
   */
  get $terminate(): Source<TerminateReason> {
    return Source.from(
      (this._events.$terminate ??= new Stream<TerminateReason>({
        lastConsumerLeft: () => (this._events.$terminate = undefined),
        consumerJoin: (s, c) => {
          if (this._status === "abort" || this._status === "complete") {
            c.push(this._status).next();
            c.terminate(this._status);
            s.terminate(this._status);
          }
        },
      })),
    );
  }
  /**
   * Delivers a value to this consumer.
   * If credit is available and the queue is empty, the handler is called immediately.
   * Otherwise the value is enqueued.
   *
   * @param value The value to deliver.
   */
  push(value: VALUE): this {
    if (this._credit > 0 && !this._queue?.size) {
      this._inProcessValue = value;
      this._options.beforeConsuming?.(this, value);
      this._events.$beforeConsuming?.push(value);
      this._handler(this, value);
      this._credit--;
    } else {
      (this._queue ??=
        this._options.queueFactory?.() ?? new DefaultQueue()).enqueue(value);
    }
    this._options.push?.(this, value);
    this._events.$push?.push(value);
    return this;
  }
  /**This is for inline values to push
   *
   * @param values
   */
  pushMany(...values: VALUE[]): this {
    return this.pushBatch(values);
  }
  /**This is for pushing a big set of values
   *
   * @param values
   */
  pushBatch(values: VALUE[]): this {
    for (let i = 0; i < values.length; i++) {
      this.push(values[i]);
    }
    return this;
  }

  /**
   * Grants one credit, allowing the next queued value (or the next upstream pull)
   * to be processed. Must be called from within the handler to continue the stream.
   */
  next(): this {
    this._credit++;

    if (!this._queue?.size) {
      if (this._inProcessValue !== EMPTY) {
        const value = this._inProcessValue;
        this._inProcessValue = EMPTY;
        this._options.afterConsuming?.(this, value);
        this._events.$afterConsuming?.push(value);
      }
      this._options.next?.(this);
      this._events.$next?.push();

      return this;
    }

    if (this._credit > 1) return this;

    while (this._credit > 0) {
      const value = this._queue.dequeue();

      if (value === EMPTY) {
        this._queue = undefined;
        if (this._status === "drain") {
          this.terminate("complete");
        } else {
          this._options.next?.(this);
          this._events.$next?.push();
        }
        break;
      }
      this._inProcessValue = value;
      this._options.beforeConsuming?.(this, value);
      this._events.$beforeConsuming?.push(value);
      this._handler(this, value);
      this._credit--;
    }
    if (!this.queue?.size && this._status === "drain") {
      this._queue = undefined;
      this.terminate("complete");
    }
    return this;
  }
  /**
   * Terminates this consumer.
   *
   * - `"abort"`: immediately stops processing and clears the queue.
   * - `"complete"`: drains remaining queued values before stopping according to the consumption rate.
   *
   * @param reason The termination reason.
   */
  terminate(reason: TerminateReason): this {
    this.push = EMPTY_THIS_FUNCTION;
    if (reason === "abort") {
      this.next = this.terminate = EMPTY_THIS_FUNCTION;
      this._status = "abort";
      this._queue?.clear();
    } else if (this._queue?.size) {
      this._status = "drain";
      this._options.drain?.(this);
      this._events.$drain?.push();
      return this;
    } else {
      this.next = this.terminate = EMPTY_THIS_FUNCTION;
      this._status = "complete";
    }

    if (this._inProcessValue !== EMPTY) {
      const value = this._inProcessValue;
      this._inProcessValue = EMPTY;
      this._options.afterConsuming?.(this, value);
      this._events.$afterConsuming?.push(value);
    }

    this._initCleanup?.(reason);

    this._options.terminate?.(this, reason);
    this._events.$terminate?.push(reason);

    this._queue = undefined;

    this._options = this._events = {};

    this._handler = EMPTY_FUNCTION;

    return this;
  }
}

export namespace Consumer {
  export type AnyConsumer = Consumer<any>;
  /** Possible lifecycle states of a consumer. */
  export type Status = "active" | "drain" | TerminateReason;
  /** The function called with each delivered value. */
  export type Handler<VALUE> = (
    consumer: Consumer<VALUE>,
    value: VALUE,
  ) => void;
  /** Cleanup function returned by the `init` option, called on termination. */
  export type InitCleanup = (reason: TerminateReason) => void;

  /**
   * Options for customising consumer behaviour.
   * All fields are optional lifecycle hooks.
   */
  export interface Options<VALUE> {
    name?: string;
    queueFactory?: () => Queue<VALUE>;
    init?: (consumer: Consumer<VALUE>) => undefined | InitCleanup;
    push?: (consumer: Consumer<VALUE>, value: VALUE) => void;
    beforeConsuming?: (consumer: Consumer<VALUE>, value: VALUE) => void;
    afterConsuming?: (consumer: Consumer<VALUE>, value: VALUE) => void;
    next?: (consumer: Consumer<VALUE>) => void;
    drain?: (consumer: Consumer<VALUE>) => void;
    terminate?: (consumer: Consumer<VALUE>, reason: TerminateReason) => void;
  }
  export type Events<VALUE> = {
    $push?: Stream<VALUE>;
    $beforeConsuming?: Stream<VALUE>;
    $afterConsuming?: Stream<VALUE>;
    $next?: Stream<void>;
    $drain?: Stream<void>;
    $terminate?: Stream<TerminateReason>;
  };
}
