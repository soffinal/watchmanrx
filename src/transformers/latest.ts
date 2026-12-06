import { Consumable } from "../core/consumable";
import { Consumer } from "../core/consumer";
import { DefaultSizedQueue } from "../core/default-sized-queue";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

/**
 * Buffers the last `n` values.
 * When a consumer created, it receives the buffered values then live values.
 * `IMPORTANT`: using latest with a none shared source like "iterableSource" or "intervalSource" and many others require `share`
 * transformer before it , otherwise by consuming it we get the latest values but
 * start the source from the beginning.
 *
 * @example
 * const buffered = intervalSource(300).pipe(share()).pipe(latest(2));
 * setTimeout(() => buffered.pipe(listen(console.log)), 2000);
 */
export class Latest<
  INPUT extends Consumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<VALUE> {
  private _queue?: DefaultSizedQueue<VALUE>;
  constructor(
    readonly $input: INPUT,
    n: number,
  ) {
    super();

    $input
      .consume(
        (c, v) => {
          (this._queue ??= new DefaultSizedQueue(n)).enqueue(v);
          c.next();
        },
        {
          terminate: () => {
            this._queue?.clear();
            this._queue = undefined;
          },
        },
      )
      .next();
  }
  override consume(
    handler: Consumer.Handler<VALUE>,
    options?: Consumer.Options | undefined,
  ): Consumer {
    const { next, terminate, ...rest } = options ?? {};

    const output$ = new Consumer(handler, {
      ...rest,
      next(c) {
        input$.next();
        next?.(c);
      },
      terminate(c, r) {
        input$.terminate(r);
        terminate?.(c, r);
      },
    });

    for (const value of this._queue ?? []) {
      output$["_push"](value);
    }

    const input$ = this.$input.consume((_, v) => output$["_push"](v), {
      terminate(_, r) {
        output$.terminate(r);
      },
    });
    return output$;
  }
}

/**
 * Buffers the last `n` values.
 * When a consumer created, it receives the buffered values then live values.
 * `IMPORTANT`: using latest with a replayable source like "iterableSource" or "intervalSource" and similare require `share`
 * transformer before it , otherwise by consuming it you get the latest values but
 * replay the source from the beginning.
 *
 * @param n Number of most-recent values to buffer.
 *
 * @example
 * const buffered = intervalSource(300).pipe(share()).pipe(latest(2));
 * setTimeout(() => buffered.pipe(listen(console.log)), 2000);
 */
export function latest<INPUT extends Consumable>(n: number) {
  return ($input: INPUT) => new Latest($input, n);
}
