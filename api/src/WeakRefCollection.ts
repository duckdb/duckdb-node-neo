/** Weak references to objects, pruned of collected ones as more are added. */
export class WeakRefCollection<T extends object> {
  private refs: WeakRef<T>[] = [];
  private lastPruneTime = 0;

  public add(item: T) {
    const now = performance.now();
    if (now - this.lastPruneTime > 1000) {
      this.lastPruneTime = now;
      this.refs = this.refs.filter((ref) => !!ref.deref());
    }
    this.refs.push(new WeakRef(item));
  }

  /** Removes and returns the items not yet collected. */
  public takeAll(): T[] {
    const items: T[] = [];
    for (const ref of this.refs) {
      const item = ref.deref();
      if (item) {
        items.push(item);
      }
    }
    this.refs = [];
    return items;
  }
}
