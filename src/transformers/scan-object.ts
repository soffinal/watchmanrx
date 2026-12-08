import { Consumable } from "../core/consumable";
import { Consumer } from "../core/consumer";
import { Source } from "../core/source";
import type { last } from "./last";
import { ValueOfConsumable } from "../core/types";

/**
 * Accumulates all values into a growing object and yields the object reference after each push.
 * The same object instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected object or an ampty object if the source has no value.
 *
 * @example
 * new ScanObject(valuesSource(["a",1], ["b",2], ["c",3]))
 * .pipe(scanObject())
 * .pipe(last())
 * .pipe(listen(console.log)); // {a:1,b:2,c:3}
 */
export class ScanObject<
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
    const object: any = {};
    return this.$input.consume(
      (c, v) => {
        object[v[0]] = v[1];
        handler(c, object);
      },
      {
        ...rest,
        terminate(c, r) {
          if (!Object.entries(object).length) handler(c, object);
          terminate?.(c, r);
        },
      },
    );
  }
}

/**
 * Accumulates all values into a growing object and yields the object reference after each push.
 * The same object instance is mutated and yielded each time for performance.
 * Use with {@link last} to get the final collected object or an ampty object if the source has no value.
 *
 * @example
 * valuesSource(["a",1], ["b",2], ["c",3])
 * .pipe(scanObject())
 * .pipe(last())
 * .pipe(listen(console.log)); // {a:1,b:2,c:3}
 */
export function scanObject<INPUT extends Consumable>() {
  return ($input: INPUT) => new ScanObject($input);
}
