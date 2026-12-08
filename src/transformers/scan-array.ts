import { Consumable } from "../core/consumable";
import { Consumer } from "../core/consumer";
import { Source } from "../core/source";
import { last } from "./last";
import { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing array and yields the array reference after each push.
 * The same array instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected array or an ampty array if the source has no value.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanArray()).pipe(last()).pipe(listen(console.log)); // [1, 2, 3]
 */
export class ScanArray<
  INPUT extends Consumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<VALUE[]> {
  constructor(private $input: INPUT) {
    super();
  }
  override consume(
    handler: Consumer.Handler<VALUE[]>,
    options?: Consumer.Options,
  ): Consumer {
    const { terminate, ...rest } = options ?? {};
    let array = new Array<VALUE>();

    return this.$input.consume(
      (c, v) => {
        array.push(v);
        handler(c, array);
      },
      {
        ...rest,
        terminate(c, r) {
          if (!array.length) handler(c, array);
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing array and yields the array reference after each push.
 * The same array instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected array or an ampty array if the source has no value.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanArray()).pipe(last()).pipe(listen(console.log)); // [1, 2, 3]
 */
export function scanArray<INPUT extends Consumable>() {
  return ($input: INPUT) => new ScanArray($input);
}
