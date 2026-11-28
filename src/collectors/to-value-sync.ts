import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { Source } from "../core/source";
import { Empty, ValueOfConsumable } from "../core/types";

export function toValueSync<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT): ValueOfConsumable<INPUT> | Empty => {
    for (const value of $input instanceof Source
      ? $input
      : Source.from($input)) {
      return value;
    }
    return EMPTY;
  };
}
