import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { Empty, ValueOfConsumable } from "../core/types";

export function toValue<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT): Promise<ValueOfConsumable<INPUT> | Empty> => {
    return new Promise<ValueOfConsumable<INPUT> | Empty>((resolve) => {
      $input
        .consume(
          (c, v) => {
            resolve(v);
            c.terminate("complete");
          },
          {
            terminate(consumer, reason) {
              resolve(EMPTY);
            },
          },
        )
        .next();
    });
  };
}
