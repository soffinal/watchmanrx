import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { Empty, ValueOfConsumable } from "../core/types";
/**
 * This is a terminal transformer.
 * It break the pipeline by retunring a promise
 * of the first value it pull or EMPTY if the source has no value
 * If you wonder how about the rest of values, precede it with
 * any accumulator transformer like `scan` followed by `last` before this one
 * or simply use the provided collectors.
 *
 * @returns Promise that resolve with value or Empty
 */
export function collect<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT): Promise<ValueOfConsumable<INPUT> | Empty> => {
    return new Promise<ValueOfConsumable<INPUT> | Empty>((resolve) => {
      $input
        .consume(
          (c, v) => {
            resolve(v);
            c.terminate("complete");
          },
          {
            terminate() {
              resolve(EMPTY);
            },
          },
        )
        .next();
    });
  };
}
