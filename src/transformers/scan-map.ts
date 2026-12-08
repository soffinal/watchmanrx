import type { Consumable } from "../core/consumable";
import type { Consumer } from "../core/consumer";
import { Source } from "../core/source";
import type { last } from "./last";
import type { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing map and yields the map reference after each push.
 * The same map instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected map or an ampty map if the source has no value..
 *
 * @example
 * new ScanMap(valuesSource(["a",1], ["b",2], ["c",3]))
 * .pipe(scanMap())
 * .pipe(last())
 * .pipe(listen(console.log)); // Map(["a",1], ["b",2], ["c",3])
 */
export class ScanMap<
  INPUT extends Consumable<readonly [any, any]>,
  VALUE extends ValueOfConsumable<INPUT> = ValueOfConsumable<INPUT>,
> extends Source<Map<VALUE[0], VALUE[1]>> {
  constructor(private $input: INPUT) {
    super();
  }
  override consume(
    handler: Consumer.Handler<Map<VALUE[0], VALUE[1]>>,
    options?: Consumer.Options,
  ): Consumer {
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
          if (!map.size) handler(c, map);
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing map and yields the map reference after each push.
 * The same map instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected map or an ampty map if the source has no value..
 *
 * @example
 * valuesSource(["a",1], ["b",2], ["c",3])
 * .pipe(scanMap())
 * .pipe(last())
 * .pipe(listen(console.log)); // Map(["a",1], ["b",2], ["c",3])
 */
export function scanMap<INPUT extends Consumable>() {
  return ($input: INPUT) => new ScanMap($input);
}
