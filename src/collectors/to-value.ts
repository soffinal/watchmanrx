import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { Empty, ValueOfConsumable } from "../core/types";

export function toValue<INPUT extends Consumable.AnyConsumable>() {
  return async ($input: INPUT): Promise<ValueOfConsumable<INPUT> | Empty> => {
    for await (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      return value as ValueOfConsumable<INPUT>;
    }
    return EMPTY;
  };
}
