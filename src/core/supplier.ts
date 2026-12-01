export class Supplier<VALUE = any> {
  push(...values: VALUE[]) {
    this.onValue?.(...values);
  }
  onValue?: (...values: VALUE[]) => void;
}
