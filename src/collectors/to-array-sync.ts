import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";

import { ValueOfConsumable } from "../core/types";
import { collectSync } from "../transformers/collect-sync";
import { last } from "../transformers/last";
import { ScanArray } from "../transformers/scan-array";

export function toArraySync<INPUT extends Consumable.AnyConsumable>() {
  return ($input: INPUT): ValueOfConsumable<INPUT>[] => {
    const value = new ScanArray($input).pipe(last()).pipe(collectSync());
    return value === EMPTY ? [] : value;
  };
}
