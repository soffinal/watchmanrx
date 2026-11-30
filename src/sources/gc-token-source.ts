import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * Yields once when the given object is garbage collected via `FinalizationRegistry`.
 * If the object is already collected at subscription time, yields immediately.
 *
 * @example
 * let obj: object | null = {};
 * gcTokenSource(obj).pipe(listen(() => console.log('collected')));
 * obj = null;
 */
export class GCTokenSource extends Source<void> {
  private ref: WeakRef<object>;
  private registry?: FinalizationRegistry<unknown>;
  constructor(token: object) {
    super();
    this.ref = new WeakRef(token);
  }
  consume(
    handler: DefaultConsumer.Handler<void>,
    options?: DefaultConsumer.Options<void> | undefined,
  ): DefaultConsumer<void> {
    const { init, ...rest } = options ?? {};
    return new DefaultConsumer(handler, {
      ...rest,
      init: (c) => {
        const obj = this.ref.deref();

        if (!obj) {
          c.push();
          c.terminate("complete");
        } else {
          this.registry = new FinalizationRegistry(() => {
            c.push();
            c.terminate("complete");
          });

          this.registry.register(obj, undefined, this);
        }

        const cleanup = init?.(c);

        return (r) => {
          cleanup?.(r);
          this.registry?.unregister(this);
        };
      },
    });
  }
}

/**
 * Yields once when the given object is garbage collected via `FinalizationRegistry`.
 * If the object is already collected at subscription time, yields immediately.
 *
 * @param token The object to watch for garbage collection.
 *
 * @example
 * let obj: object | null = {};
 * gcTokenSource(obj).pipe(listen(() => console.log('collected')));
 * obj = null;
 */
export function gcTokenSource(token: object): GCTokenSource {
  return new GCTokenSource(token);
}
