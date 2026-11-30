import { DefaultConsumer } from "./default-consumer";

/**
 * Represents any object that can create a {@link DefaultConsumer} .
 * The fundamental interface of the stream engine — anything with a `consume` method
 * participates in the credit-driven pipeline.
 *
 * @template VALUE The type of values emitted.
 */
export interface Consumable<VALUE> {
  readonly name: string;
  consume(
    handler: DefaultConsumer.Handler<VALUE>,
    options?: DefaultConsumer.Options<VALUE>,
  ): DefaultConsumer<VALUE>;
}

export namespace Consumable {
  export type AnyConsumable = Consumable<any>;
  export type InferValue<T extends AnyConsumable> =
    T extends Consumable<infer V> ? V : never;
}
