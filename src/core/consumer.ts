import { Status, TerminateReason } from "./types";

export interface Consumer {
  readonly name: string;
  readonly credit: number;
  readonly status: Status;
  readonly queueSize: number;
  next(): this;
  terminate(reason: TerminateReason): this;
}
