import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";
import { Empty, ValueOfConsumable } from "../core/types";

/**
 * Yields the first value received then terminates.
 * Or yields the value when the {@link predicate} return `true` then terminates.
 * Or yield EMPTY if the source is empty or all {@link predicate} calls return `false`.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(first()).pipe(listen(console.log)); // 1
 */
export class First<
  INPUT extends Consumable.AnyConsumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<VALUE | Empty> {
  constructor(
    private $input: INPUT,
    private predicate?: (value: VALUE, index: number) => boolean,
  ) {
    super();
  }
  override consume(
    handler: DefaultConsumer.Handler<VALUE | Empty>,
    options?: DefaultConsumer.Options<VALUE | Empty> | undefined,
  ): DefaultConsumer<VALUE | Empty> {
    const { terminate, ...rest } = options ?? {};
    const { predicate } = this;

    let value: VALUE | Empty = EMPTY;
    let index = 0;

    return this.$input.consume(
      !predicate
        ? (c, v) => {
            value = v;
            c.terminate("complete");
          }
        : (c, v) => {
            if (predicate(v, index++)) {
              value = v;
              c.terminate("complete");
            } else {
              c.next();
            }
          },
      {
        ...rest,
        terminate(c, r) {
          handler(c, value);
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Yields the first value received then terminates.
 * Or yields the value when the {@link predicate} return `true` then terminates.
 * Or yield EMPTY if the source is empty or all {@link predicate} calls return `false`.
 *
 * @param predicate
 *
 * @example
 * valuesSource(1, 2, 3).pipe(first()).pipe(listen(console.log)); // 1
 */
export function first<
  INPUT extends Consumable.AnyConsumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
>(predicate?: (value: VALUE, index: number) => boolean) {
  return ($input: INPUT) => new First($input, predicate);
}
