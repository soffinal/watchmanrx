import { Consumable } from "../core/consumable";
import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";

/**
 * Yields the running count of each value received.
 * all aggregate transformers like this one yield each step,
 * this is useful for tracking intermediate aggregates and can even be paused at any point
 * To get the final count, just pipe `last()` transformer after it.
 *
 * @example
 * valuesSource('a','b','c').pipe(count()).pipe(last()).pipe(listen(console.log)); // 3
 */
export class Count<
  INPUT extends Consumable.AnyConsumable,
> extends Source<number> {
  constructor(private $input: INPUT) {
    super();
  }

  override consume(
    handler: DefaultConsumer.Handler<number>,
    options?: DefaultConsumer.Options<number> | undefined,
  ): DefaultConsumer<number> {
    let count = 0;

    return this.$input.consume((c, v) => {
      handler(c, ++count);
    }, options);
  }
}

/**
 * Yields the running count of each value received.
 * all aggregate transformers like this one yield each step,
 * this is useful for tracking intermediate aggregates and can even be paused at any point
 * To get the final count, just pipe `last()` transformer after it
 *
 * @example
 * valuesSource('a','b','c').pipe(count()).pipe(last()).pipe(listen(console.log)); // 3
 */
export function count<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT) => new Count($input);
}
