import { DefaultConsumer } from "./default-consumer";
import { TerminateReason } from "./types";

/**
 * A set of {@link DefaultConsumer}s that a {@link Stream} broadcasts values to.
 * Implementations handle fan-out and lifecycle management.
 *
 * @template VALUE The type of values pushed to consumers.
 */
export interface ConsumerSet<VALUE> extends Iterable<DefaultConsumer<VALUE>> {
  readonly size: number;
  push(value: VALUE): void;
  add(consumer: DefaultConsumer<VALUE>): void;
  delete(consumer: DefaultConsumer<VALUE>): boolean;
  terminate(reason: TerminateReason): void;
}
export namespace ConsumerSet {
  export type AnyConsumer = DefaultConsumer<any>;
}
