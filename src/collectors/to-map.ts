import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { ValueOfConsumable } from "../core/types";

export function toMap<INPUT extends Consumable<readonly [any, any]>>(
  n?: number,
) {
  return async (
    $input: INPUT,
  ): Promise<Map<ValueOfConsumable<INPUT>[0], ValueOfConsumable<INPUT>[1]>> => {
    let count = n ?? 0;
    const values = new Map<
      ValueOfConsumable<INPUT>[0],
      ValueOfConsumable<INPUT>[1]
    >();
    for await (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      values.set(value[0], value[1]);
      if (--count === 0) break;
    }
    return values;
  };
}
