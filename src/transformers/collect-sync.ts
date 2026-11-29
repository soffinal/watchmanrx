import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";
import { Empty, ValueOfConsumable } from "../core/types";
/**
 * This is a terminal transformer.
 * It break the pipeline by retunring
 * the first value it pull or EMPTY if the source has no value
 * If you wonder how about the rest of values, precede it with
 * any accumulator transformer like `scan` followed by `last` before this one
 * or simply use the provided collectors.
 *
 * @returns value or EMPTY
 */
export function collectSync<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT): ValueOfConsumable<INPUT> | Empty => {
    let value: any = EMPTY;
    $input
      .consume((c, v) => {
        value = v;
        c.terminate("complete");
      })
      .next();
    return value;
  };
}
