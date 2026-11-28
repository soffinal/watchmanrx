import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

export function arraySyncCollector<INPUT extends Consumable.AnyConsumable>(
  n?: number,
) {
  return ($input: INPUT): ValueOfConsumable<INPUT>[] => {
    let count = n ?? 0;
    const values: ValueOfConsumable<INPUT>[] = [];

    for (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      values.push(value);
      if (--count === 0) break;
    }
    return values;
  };
}
