import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * Yields once when the given `AbortSignal` is aborted, then completes.
 * If the signal is already aborted at subscription time, yields immediately.
 *
 * @example
 * const controller = new AbortController();
 * abortSignalSource(controller.signal).pipe(listen(() => console.log('aborted')));
 * controller.abort();
 */

export class AbortSignalSource extends Source<void> {
  constructor(private signal: AbortSignal) {
    super();
  }
  consume(
    handler: DefaultConsumer.Handler<void>,
    options?: DefaultConsumer.Options<void>,
  ): DefaultConsumer<void> {
    const { init, terminate, ...rest } = options ?? {};

    let abortController = new AbortController();

    return new DefaultConsumer(handler, {
      ...rest,
      init: (consumer) => {
        if (this.signal.aborted) {
          consumer.push();
          consumer.terminate("complete");
        } else {
          this.signal.addEventListener(
            "abort",
            () => {
              consumer.push();
              consumer.terminate("complete");
            },
            {
              signal: abortController.signal,
            },
          );
        }
        return init?.(consumer);
      },
      terminate(consumer, reason) {
        abortController.abort();
        terminate?.(consumer, reason);
      },
    });
  }
}

/**
 * Yields once when the given `AbortSignal` is aborted, then completes.
 * If the signal is already aborted at subscription time, yields immediately.
 *
 * @param signal The `AbortSignal` to observe.
 *
 * @example
 * const controller = new AbortController();
 * abortSignalSource(controller.signal).pipe(listen(() => console.log('aborted')));
 * controller.abort();
 */
export function abortSignalSource(signal: AbortSignal): AbortSignalSource {
  return new AbortSignalSource(signal);
}
