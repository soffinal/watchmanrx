import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * `Replayable`
 *
 * Calls `fn` once, yield the result then completes.
 *
 * @example
 * functionSource(() => Math.random()).pipe(listen(console.log));
 */
export class FunctionSource<VALUE> extends Source<VALUE> {
  constructor(private fn: (...args: any[]) => VALUE) {
    super();
  }

  override consume(
    handler: DefaultConsumer.Handler<VALUE>,
    options?: DefaultConsumer.Options<VALUE> | undefined,
  ): DefaultConsumer<VALUE> {
    const { next, ...rest } = options ?? {};
    const { fn } = this;

    return new DefaultConsumer(
      (c, v) => {
        c.terminate("complete");
        handler(c, v);
      },
      {
        ...rest,
        next(c) {
          c.push(fn());
          next?.(c);
        },
      },
    );
  }
}
/**
 * `Replayable`
 *
 * Calls `fn` once, yield the result then completes.
 *
 * @param fn Function called once to produce the yielded value.
 *
 * @example
 * functionSource(() => Math.random()).pipe(listen(console.log));
 */
export function functionSource<VALUE>(
  fn: (...args: any[]) => VALUE,
): FunctionSource<VALUE> {
  return new FunctionSource(fn);
}
