import { Consumable } from "../core/consumable";
import { Consumer } from "../core/consumer";
import { Source } from "../core/source";
import { last } from "./last";
import { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing set and yields the set reference after each push.
 * The same set instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected set or an ampty set if the source has no value.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanSet()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export class ScanSet<
  INPUT extends Consumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<Set<VALUE>> {
  constructor(private $input: INPUT) {
    super();
  }
  override consume(
    handler: Consumer.Handler<Set<VALUE>>,
    options?: Consumer.Options,
  ): Consumer {
    const { terminate, ...rest } = options ?? {};
    let set = new Set<VALUE>();

    return this.$input.consume(
      (c, v) => {
        set.add(v);
        handler(c, set);
      },
      {
        ...rest,
        terminate(c, r) {
          if (!set.size) handler(c, set);
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing set and yields the set reference after each push.
 * The same set instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected set or an ampty set if the source has no value.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanSet()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export function scanSet<INPUT extends Consumable>() {
  return ($input: INPUT) => new ScanSet($input);
}
