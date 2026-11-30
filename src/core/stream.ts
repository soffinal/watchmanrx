import { SourceDriver, Status, TerminateReason } from "./types";
import { DefaultConsumer } from "./default-consumer";
import { EMPTY_THIS_FUNCTION } from "./consts";
import { DefaultConsumerSet } from "./default-consumer-set";
import { Source } from "./source";
import { ConsumerSet } from "./consumer-set";
import { Consumable } from "./consumable";

/**
 * A multicast push source that broadcasts values to all its {@link DefaultConsumer}s.
 *
 * `Stream` is the primary building block for hot event sources. It extends {@link Source}
 * and exposes lifecycle event streams (`$push`, `$next`, `$consumerJoin`, etc.) as
 * first-class `Source`s so you can observe internal stream activity without special tooling.
 *
 * When consuming `$next` source or providing `next` option hook those are triggered by the fastest {@link DefaultConsumer},
 * so all {@link DefaultConsumer}s will get the pushed value and may buffer it if their queues are not empty or they are asynchronous  ,
 * that's mean fastest {@link DefaultConsumer} is the dirver and the others are the followers but this can change if the fastest become slower,
 * and we can determine/force the driver by making the other {@link DefaultConsumer}s passive by piping `passive` transformer
 *
 * @example
 * const stream = new Stream<number>();
 * stream.consume((consumer, value) => { console.log(value); consumer.next(); }).next();
 * stream.pushMany(1,2,3);
 * stream.terminate("complete");
 */
export class Stream<VALUE>
  extends Source<VALUE>
  implements Disposable, AsyncDisposable
{
  /** The number of instances (used for default names) */
  private static instancesCount = -1;

  private _options: Stream.Options<VALUE>;
  private _events: Stream.Events<VALUE>;
  private _consumerSet: ConsumerSet<VALUE>;
  private _status: Status;
  private _initCleanup?: (reason: TerminateReason) => void;
  private pulling = false;
  private _requests = 0;
  private _lastRequestConsumer?: DefaultConsumer<VALUE>;
  constructor(options?: Stream.Options<VALUE>) {
    super(options?.name ?? "stream");
    Stream.instancesCount++;

    this._options = options ?? {};
    this._events = {};

    this._consumerSet =
      this._options.consumerSetFactory?.() ?? new DefaultConsumerSet();
    this._status = "active";

    if (this.status === "active")
      this._initCleanup = this._options?.init?.(this);
  }
  /** Terminates the stream with `"complete"` when used with the `await using` keyword. */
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
  /** Terminates the stream with `"abort"` when used with the `using` keyword. */
  [Symbol.dispose]() {
    this.terminate("abort");
  }

  get options(): Stream.Options<VALUE> {
    return this._options;
  }
  set options(
    options: Omit<Stream.Options<VALUE>, "consumerSetFactory" | "init">,
  ) {
    this._options = options;
  }
  getOption<NAME extends keyof Stream.Options<VALUE>>(
    name: NAME,
  ): Stream.Options<VALUE>[NAME] {
    return this._options[name];
  }
  setOption<
    NAME extends keyof Omit<
      Stream.Options<VALUE>,
      "consumerSetFactory" | "init"
    >,
  >(
    name: NAME,
    value: Omit<Stream.Options<VALUE>, "consumerSetFactory" | "init">[NAME],
  ): this {
    this._options[name] = value;
    return this;
  }
  /**  {@link ConsumerSet} is the consumers manager*/
  get consumerSet(): ConsumerSet<VALUE> {
    return this._consumerSet;
  }
  get status(): Status {
    return this._status;
  }
  /** Yields every value passed to {@link push}. */
  get $push(): Source<VALUE> {
    return Source.from(
      (this._events.$push ??= new Stream<VALUE>({
        lastConsumerLeft: () => (this._events.$push = undefined),
      })),
    );
  }
  /** Yields the fastest {@link DefaultConsumer} that called `next()`. */
  get $fastestConsumerNext(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$fastestConsumerNext ??= new Stream<DefaultConsumer<VALUE>>(
        {
          lastConsumerLeft: () =>
            (this._events.$fastestConsumerNext = undefined),
        },
      )),
    );
  }
  get $slowestConsumerNext(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$slowestConsumerNext ??= new Stream<DefaultConsumer<VALUE>>(
        {
          lastConsumerLeft: () =>
            (this._events.$slowestConsumerNext = undefined),
        },
      )),
    );
  }

  /** Yields every {@link DefaultConsumer} created via {@link consume}. */
  get $consumerJoin(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$consumerJoin ??= new Stream<DefaultConsumer<VALUE>>({
        lastConsumerLeft: () => (this._events.$consumerJoin = undefined),
      })),
    );
  }
  /** Yields every {@link DefaultConsumer} terminated independently or terminated by the stream termination. */
  get $consumerLeft(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$consumerLeft ??= new Stream<DefaultConsumer<VALUE>>({
        lastConsumerLeft: () => (this._events.$consumerLeft = undefined),
      })),
    );
  }
  /** Yields the first {@link DefaultConsumer} created when the stream had no consumers. */
  get $firstConsumerJoin(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$firstConsumerJoin ??= new Stream<DefaultConsumer<VALUE>>({
        lastConsumerLeft: () => (this._events.$firstConsumerJoin = undefined),
      })),
    );
  }
  /** Yields the last {@link DefaultConsumer} to leave when the stream becomes empty. */
  get $lastConsumerLeft(): Source<DefaultConsumer<VALUE>> {
    return Source.from(
      (this._events.$lastConsumerLeft ??= new Stream<DefaultConsumer<VALUE>>({
        lastConsumerLeft: () => (this._events.$lastConsumerLeft = undefined),
      })),
    );
  }
  /** Yields `void` when the stream enters the drain state. */
  get $drain(): Source<void> {
    return Source.from(
      (this._events.$drain ??= new Stream<void>({
        lastConsumerLeft: () => (this._events.$drain = undefined),
      })),
    );
  }
  /**
   * Yields the {@link TerminateReason} when the stream terminates.
   * Late {@link DefaultConsumer}s created receive the reason immediately if already terminated.
   */
  get $terminate(): Source<TerminateReason> {
    return Source.from(
      (this._events.$terminate ??= new Stream<TerminateReason>({
        lastConsumerLeft: () => (this._events.$terminate = undefined),
        consumerJoin: (s, c) => {
          if (this._status === "abort" || this._status === "complete") {
            s.push(this._status);
            c.next();
            c.terminate(this._status);
            s.terminate(this._status);
          }
        },
      })),
    );
  }
  /**
   * Broadcasts `value` to all consumers.
   * Replaced with a no-op after termination.
   *
   * @param value
   */
  push(value: VALUE): this {
    this.pulling = false;
    this._options.push?.(this, value);
    this._events.$push?.push(value);
    this._consumerSet.push(value);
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
   * create a new consumer for this stream.
   * Fires `firstConsumerJoin` and `consumerJoin` lifecycle hooks.
   *
   * @param handler The value handler.
   * @param options DefaultConsumer options including lifecycle hooks.
   * @returns  - {@link DefaultConsumer}
   */
  consume(
    handler: DefaultConsumer.Handler<VALUE>,
    options?: DefaultConsumer.Options<VALUE>,
  ): DefaultConsumer<VALUE> {
    this._requests++;

    const { next, terminate, ...rest } = options ?? {};

    const consumerOptions: DefaultConsumer.Options<VALUE> = {
      ...rest,
      next: (consumer) => {
        if (!this.pulling) {
          this.pulling = true;
          this._options.fastestConsumerNext?.(this, consumer);
          this._events.$fastestConsumerNext?.push(consumer);
        }

        this._requests--;

        if (this._requests <= 0) {
          this._requests = this._consumerSet.size;
          this._lastRequestConsumer = undefined;
          this._options.slowestConsumerNext?.(this, consumer);
          this._events.$slowestConsumerNext?.push(consumer);
        } else {
          this._lastRequestConsumer = consumer;
        }

        next?.(consumer);
      },

      terminate: (consumer, reason) => {
        if (this._consumerSet.delete(consumer)) {
          this._requests--;
          if (this._requests <= 0 && this._lastRequestConsumer) {
            this._requests = this._consumerSet.size;
            const lastRequestConsumer = this._lastRequestConsumer;
            this._lastRequestConsumer = undefined;
            this._options.slowestConsumerNext?.(this, lastRequestConsumer);
            this._events.$slowestConsumerNext?.push(lastRequestConsumer);
          }

          this._options.consumerLeft?.(this, consumer);
          this._events.$consumerLeft?.push(consumer);

          if (!this._consumerSet.size) {
            this._options.lastConsumerLeft?.(this, consumer);
            this._events.$lastConsumerLeft?.push(consumer);
            if (this._status === "drain") this.terminate("complete");
          }
        }

        terminate?.(consumer, reason);
      },
    };

    const consumer =
      this._options.consumerFactory?.(handler, consumerOptions) ??
      new DefaultConsumer(handler, consumerOptions);

    this._consumerSet.add(consumer);

    if (this._consumerSet.size === 1) {
      this._options.firstConsumerJoin?.(this, consumer);
      this._events.$firstConsumerJoin?.push(consumer);
    }

    this._options.consumerJoin?.(this, consumer);
    this._events.$consumerJoin?.push(consumer);

    return consumer;
  }
  /**
   * Terminates the stream.
   *
   * - `"abort"`: immediately stops, clears all consumer queues.
   * - `"complete"`: drains remaining consumer queues before stopping.
   *
   * @param reason The termination reason `abort` or `complete`.
   */
  terminate(reason: TerminateReason): this {
    this.push = EMPTY_THIS_FUNCTION;
    this.consume = (handler, options) =>
      new DefaultConsumer(handler, options).terminate(reason);

    if (reason === "abort") {
      this.terminate = EMPTY_THIS_FUNCTION;
      this._status = "abort";
    } else if (this._consumerSet.size) {
      this._status = "drain";
      this._options.drain?.(this);
      this._events.$drain?.push();

      this._consumerSet.terminate("complete");

      return this;
    } else {
      this.terminate = EMPTY_THIS_FUNCTION;
      this._status = "complete";
    }

    this._consumerSet.terminate(reason);
    this._initCleanup?.(reason);

    this._options.terminate?.(this, reason);
    this._events.$terminate?.push(reason);

    Object.values(this._events).forEach((stream) => stream.terminate(reason));

    this._options = this._events = {};

    return this;
  }

  /**
   * Creates a `Stream` that pulls from a {@link Consumable} source.
   * Bridges unicast sources into a multicast `Stream`, pulling from the source
   * is triggered by the faster or slow consumer and all consumers will get the value,
   * so slower ones will buffer the value and consume it at their own pace.
   *
   * @param consumable The upstream consumable to pull from.
   * @param options Optional stream options.
   */
  static override from<VALUE>(
    consumable: Consumable<VALUE>,
    options?: Stream.FromOptions<VALUE>,
  ): Stream<VALUE> {
    const {
      firstConsumerJoin,
      fastestConsumerNext,
      slowestConsumerNext,
      sourceDriver = "fastest",
      terminate,
      ...rest
    } = options ?? {};

    let consumableConsumer: DefaultConsumer<VALUE>;

    return new Stream({
      ...rest,
      fastestConsumerNext,
      slowestConsumerNext,
      firstConsumerJoin(stream, consumer) {
        consumableConsumer = consumable.consume(
          (_, value) => stream.push(value),
          {
            terminate: (_, reason) => stream.terminate(reason),
          },
        );
        firstConsumerJoin?.(stream, consumer);
      },
      ...(sourceDriver === "fastest"
        ? {
            fastestConsumerNext(stream, consumer) {
              consumableConsumer.next();
              fastestConsumerNext?.(stream, consumer);
            },
          }
        : {
            slowestConsumerNext(stream, consumer) {
              consumableConsumer.next();
              slowestConsumerNext?.(stream, consumer);
            },
          }),
      terminate(stream, reason) {
        consumableConsumer.terminate(reason);
        terminate?.(stream, reason);
      },
    });
  }
}

export namespace Stream {
  export type AnyStream = Stream<any>;

  export interface Options<VALUE> {
    name?: string;
    consumerSetFactory?: () => ConsumerSet<VALUE>;
    consumerFactory?: (
      handler: DefaultConsumer.Handler<VALUE>,
      options?: DefaultConsumer.Options<VALUE>,
    ) => DefaultConsumer<VALUE>;
    init?: (
      stream: Stream<VALUE>,
    ) => undefined | ((reason: TerminateReason) => void);
    push?: (stream: Stream<VALUE>, value: VALUE) => void;
    fastestConsumerNext?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    slowestConsumerNext?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    consumerJoin?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    consumerLeft?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    firstConsumerJoin?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    lastConsumerLeft?: (
      stream: Stream<VALUE>,
      consumer: DefaultConsumer<VALUE>,
    ) => void;
    drain?: (stream: Stream<VALUE>) => void;
    terminate?: (stream: Stream<VALUE>, reason: TerminateReason) => void;
  }

  export interface FromOptions<VALUE> extends Stream.Options<VALUE> {
    sourceDriver?: SourceDriver;
  }

  export type Events<VALUE> = {
    $push?: Stream<VALUE>;
    $fastestConsumerNext?: Stream<DefaultConsumer<VALUE>>;
    $slowestConsumerNext?: Stream<DefaultConsumer<VALUE>>;
    $consumerJoin?: Stream<DefaultConsumer<VALUE>>;
    $consumerLeft?: Stream<DefaultConsumer<VALUE>>;
    $firstConsumerJoin?: Stream<DefaultConsumer<VALUE>>;
    $lastConsumerLeft?: Stream<DefaultConsumer<VALUE>>;
    $drain?: Stream<void>;
    $terminate?: Stream<TerminateReason>;
  };
}
