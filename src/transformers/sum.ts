import { Consumable } from "../core/consumable";
import { DefaultConsumer } from "../core/default-consumer";
import { Source } from "../core/source";
import { last } from "./last";
/**
 * Yields the running sum after each numeric value.
 * all aggregate transformers like this one yield each step,
 * this is useful for tracking intermediate aggregates and can even be paused at any point
 * To get the final count, just pipe {@link last} transformer after it.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(sum()).pipe(last()).pipe(listen(console.log)); // 6
 */
export class Sum<INPUT extends Consumable<number>> extends Source<number> {
  constructor(private $input: INPUT) {
    super();
  }

  override consume(
    handler: DefaultConsumer.Handler<number>,
    options?: DefaultConsumer.Options<number>,
  ): DefaultConsumer<number> {
    let total = 0;

    return this.$input.consume((c, v) => {
      total += v;
      handler(c, total);
    }, options);
  }
}

/**
 * Yields the running sum after each numeric value.
 * all aggregate transformers like this one yield each step,
 * this is useful for tracking intermediate aggregates and can even be paused at any point
 * To get the final count, just pipe {@link last} transformer after it.
 *
 * @example
 * valuesSource(1, 2, 3).pipe(sum()).pipe(last()).pipe(listen(console.log)); // 6
 */
export function sum<INPUT extends Consumable<number>>() {
  return ($input: INPUT) => new Sum($input);
}
