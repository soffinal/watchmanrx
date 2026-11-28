import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

export function toSetSync<INPUT extends Consumable.AnyConsumable>(n?: number) {
  return ($input: INPUT): Set<ValueOfConsumable<INPUT>> => {
    let count = n ?? 0;
    const values = new Set<ValueOfConsumable<INPUT>>();
    for (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      values.add(value);
      if (--count === 0) break;
    }
    return values;
  };
}
