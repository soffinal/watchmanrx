import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

export function toObjectSync<INPUT extends Consumable<readonly [any, any]>>(
  n?: number,
) {
  return (
    $input: INPUT,
  ): Record<ValueOfConsumable<INPUT>[0], ValueOfConsumable<INPUT>[1]> => {
    let count = n ?? 0;
    const object: any = {};
    for (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      object[value[0]] = value[1];
      if (--count === 0) break;
    }
    return object;
  };
}
