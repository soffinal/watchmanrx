import { EMPTY } from "../core/consts";
import { Consumable } from "../core/consumable";

import { ValueOfConsumable } from "../core/types";
import { collect } from "../transformers/collect";
import { last } from "../transformers/last";
import { ScanArray } from "../transformers/scan-array";

export function toArray<INPUT extends Consumable.AnyConsumable>() {
  return async ($input: INPUT): Promise<ValueOfConsumable<INPUT>[]> =>
    new ScanArray($input)
      .pipe(last())
      .pipe(collect())
      .then((v) => (v === EMPTY ? [] : v));
}
