import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * `Replayable`
 *
 * Yields integers from `start` (inclusive) to `end` (exclusive), then completes.
 *
 * @example
 * rangeSource(1, 5).pipe(listen(console.log)); // 1, 2, 3, 4
 */
export class RangeSource extends Source<number> {
  constructor(
    private start: number,
    private end: number,
  ) {
    super();
  }

  override consume(
    handler: DefaultConsumer.Handler<number>,
    options?: DefaultConsumer.Options<number> | undefined,
  ): DefaultConsumer<number> {
    const { next, ...rest } = options ?? {};
    let { start, end } = this;

    return new DefaultConsumer(handler, {
      ...rest,
      next(c) {
        const value = start++;
        if (value >= end) c.terminate("complete");
        c.push(value);
        next?.(c);
      },
    });
  }
}
/**
 * `Replayable`
 *
 * Yields integers from `start` (inclusive) to `end` (exclusive), then completes.
 *
 * @param start First integer to yield (inclusive).
 * @param end Upper bound (exclusive).
 *
 * @example
 * rangeSource(1, 5).pipe(listen(console.log)); // 1, 2, 3, 4
 */
export function rangeSource(start: number, end: number): RangeSource {
  return new RangeSource(start, end);
}
