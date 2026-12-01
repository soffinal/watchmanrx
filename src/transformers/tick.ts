import { Consumable } from "../core/consumable";
import { Consumer } from "../core/consumer";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

/**
 * Delays only the first value by `ms` milliseconds or next tick if ms is not provided.
 * All subsequent values pass through immediately without delay.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(tick(500)).pipe(listen(console.log)); // 1 delayed, 2 and 3 immediate
 */
export class Tick<
  INPUT extends Consumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
  MS extends number = 0,
> extends Source<VALUE> {
  constructor(
    private $input: INPUT,
    private ms = 0 as MS,
  ) {
    super();
  }
  override consume(
    handler: Consumer.Handler<VALUE>,
    options?: Consumer.Options<VALUE> | undefined,
  ): Consumer<VALUE> {
    let ms = this.ms;
    return ms <= 0
      ? this.$input.consume((c, v) => {
          queueMicrotask(() => {
            c["_handler"] = handler;
            handler(c, v);
          });
        }, options)
      : this.$input.consume((c, v) => {
          setTimeout(() => {
            c["_handler"] = handler;
            handler(c, v);
          }, ms);
        }, options);
  }
}
/**
 * Delays only the first value by `ms` milliseconds or next tick if ms is not provided.
 * All subsequent values pass through immediately without delay.
 *
 * @param ms Milliseconds to delay the first value only.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(tick(500)).pipe(listen(console.log)); // 1 delayed, 2 and 3 immediate
 */
export function tick<INPUT extends Consumable, MS extends number = 0>(
  ms = 0 as MS,
) {
  return ($input: INPUT) => new Tick($input, ms);
}
