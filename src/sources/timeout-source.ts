import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * `Replayable`
 *
 * Yields a single value after `ms` milliseconds via `setTimeout`, then completes.
 *
 * @example
 * timeoutSource(1000, 'done').pipe(listen(console.log));
 */
export class TimeoutSource<
  MS extends number,
  VALUE = void,
> extends Source<VALUE> {
  constructor(
    private ms: MS,
    private value?: VALUE,
  ) {
    super();
  }

  consume(
    handler: DefaultConsumer.Handler<VALUE>,
    options?: DefaultConsumer.Options<VALUE>,
  ): DefaultConsumer<VALUE> {
    const { init, ...rest } = options ?? {};
    const { ms, value } = this;

    return new DefaultConsumer(handler, {
      ...rest,

      init: (consumer) => {
        const timer = setTimeout(() => {
          consumer.push(value as VALUE);
          consumer.terminate("complete");
        }, ms);

        const cleanup = init?.(consumer);

        return (reason) => {
          cleanup?.(reason);
          clearTimeout(timer);
        };
      },
    });
  }
}
/**
 * `Replayable`
 *
 * Yields a single value after `ms` milliseconds via `setTimeout`, then completes.
 *
 * @param ms Delay in milliseconds.
 * @param value Optional value to yield (defaults to `undefined`).
 *
 * @example
 * timeoutSource(1000, 'done').pipe(listen(console.log));
 */
export function timeoutSource<MS extends number, VALUE = void>(
  ms: MS,
  value?: VALUE,
): TimeoutSource<MS, VALUE> {
  return new TimeoutSource(ms, value);
}
