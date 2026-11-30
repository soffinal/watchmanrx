import { Consumable } from "../core/consumable";
import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";
import { last } from "./last";
import { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing map and yields the map reference after each push.
 * The same map instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected map.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanMap()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export class ScanMap<
  INPUT extends Consumable<readonly [any, any]>,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<Map<VALUE[0], VALUE[1]>> {
  constructor(private $input: INPUT) {
    super();
  }
  override consume(
    handler: DefaultConsumer.Handler<Map<VALUE[0], VALUE[1]>>,
    options?: DefaultConsumer.Options<Map<VALUE[0], VALUE[1]>> | undefined,
  ): DefaultConsumer<Map<VALUE[0], VALUE[1]>> {
    const { terminate, ...rest } = options ?? {};
    let map = new Map<VALUE[0], VALUE[1]>();

    return this.$input.consume(
      (c, v) => {
        map.set(v[0], v[1]);
        handler(c, map);
      },
      {
        ...rest,
        terminate(c, r) {
          (map as any) = null;
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing map and yields the map reference after each push.
 * The same map instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected map.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(scanMap()).pipe(last()).pipe(listen(console.log)); // Set(1, 2, 3)
 */
export function scanMap<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT) => new ScanMap($input);
}
