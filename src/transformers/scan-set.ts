import { Consumable } from "../core/consumable";
import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";
import { last } from "./last";
import { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing set and yields the set reference after each push.
 * The same set instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected set.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanSet()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export class ScanSet<
  INPUT extends Consumable.AnyConsumable,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<Set<VALUE>> {
  constructor(private $input: INPUT) {
    super();
  }
  override consume(
    handler: DefaultConsumer.Handler<Set<VALUE>>,
    options?: DefaultConsumer.Options<Set<VALUE>> | undefined,
  ): DefaultConsumer<Set<VALUE>> {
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
          (set as any) = null;
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing set and yields the set reference after each push.
 * The same set instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected set.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanSet()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export function scanSet<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT) => new ScanSet($input);
}
