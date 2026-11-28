import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

export function arrayCollector<INPUT extends Consumable.AnyConsumable>(
  n?: number,
) {
  return async ($input: INPUT): Promise<ValueOfConsumable<INPUT>[]> => {
    let count = n ?? 0;
    const values: ValueOfConsumable<INPUT>[] = [];
    for await (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      values.push(value);
      if (--count === 0) break;
    }
    return values;
  };
}
