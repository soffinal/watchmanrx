import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * Yields DOM events of the given type from an `EventTarget`.
 * Create an event listener for each consumer
 *
 * @example
 * eventTargetSource(window, 'click').pipe(listen(e => console.log(e.type)));
 */
export class EventTargetSource<
  EVENT_TYPE extends keyof HTMLElementEventMap | (string & {}),
> extends Source<
  EVENT_TYPE extends keyof HTMLElementEventMap
    ? HTMLElementEventMap[EVENT_TYPE]
    : Event
> {
  constructor(
    private target: EventTarget,
    private eventType: EVENT_TYPE,
  ) {
    super();
  }

  consume(
    handler: DefaultConsumer.Handler<
      EVENT_TYPE extends keyof HTMLElementEventMap
        ? HTMLElementEventMap[EVENT_TYPE]
        : Event
    >,
    options?: DefaultConsumer.Options<
      EVENT_TYPE extends keyof HTMLElementEventMap
        ? HTMLElementEventMap[EVENT_TYPE]
        : Event
    >,
  ): DefaultConsumer<
    EVENT_TYPE extends keyof HTMLElementEventMap
      ? HTMLElementEventMap[EVENT_TYPE]
      : Event
  > {
    const { init, terminate, ...rest } = options ?? {};

    let abortController = new AbortController();

    return new DefaultConsumer(handler, {
      ...rest,
      init: (c) => {
        this.target.addEventListener(this.eventType, (e: any) => c.push(e), {
          signal: abortController.signal,
        });
        return init?.(c);
      },
      terminate(c, r) {
        abortController.abort();
        terminate?.(c, r);
      },
    });
  }
}
/**
 * Yields DOM events of the given type from an `EventTarget`.
 * Create an event listener for each consumer
 *
 * @param target The `EventTarget` to listen on.
 * @param eventType The event type string.
 *
 * @example
 * eventTargetSource(window, 'click').pipe(listen(e => console.log(e.type)));
 */
export function eventTargetSource<
  EVENT_TYPE extends keyof HTMLElementEventMap | (string & {}),
>(target: EventTarget, eventType: EVENT_TYPE): EventTargetSource<EVENT_TYPE> {
  return new EventTargetSource(target, eventType);
}
