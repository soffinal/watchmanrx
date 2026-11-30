import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * `replayable`
 *
 * Yields an incrementing counter every `ms` milliseconds via `setInterval`.
 * Never completes on its own — must be terminated externally.
 *
 * @example
 * intervalSource(500).pipe(take(3)).pipe(listen(console.log)); // 0, 1, 2
 */
export class IntervalSource<MS extends number> extends Source<number> {
  constructor(private ms: MS) {
    super();
  }
  consume(
    handler: DefaultConsumer.Handler<number>,
    options?: DefaultConsumer.Options<number>,
  ): DefaultConsumer<number> {
    const { init, ...rest } = options ?? {};
    let count = 0;
    return new DefaultConsumer(handler, {
      ...rest,
      init: (consumer) => {
        const timer = setInterval(() => consumer.push(count++), this.ms);

        const cleanup = init?.(consumer);

        return (reason) => {
          cleanup?.(reason);
          clearInterval(timer);
        };
      },
    });
  }
}
/**
 * `replayable`
 *
 * Yields an incrementing counter every `ms` milliseconds via `setInterval`.
 * Never completes on its own — must be terminated externally.
 *
 * @param ms Interval in milliseconds.
 *
 * @example
 * intervalSource(500).pipe(take(3)).pipe(listen(console.log)); // 0, 1, 2
 */
export function intervalSource<MS extends number>(ms: MS): IntervalSource<MS> {
  return new IntervalSource(ms);
}
