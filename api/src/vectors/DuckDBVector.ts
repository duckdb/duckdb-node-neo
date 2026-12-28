import duckdb from '@duckdb/node-bindings';
import { DuckDBType } from '../DuckDBType';
import { DuckDBValue } from '../values';

export abstract class DuckDBVector<TValue extends DuckDBValue = DuckDBValue> {
  public static standardSize(): number {
    return duckdb.vector_size();
  }
  public abstract get type(): DuckDBType;
  public abstract get itemCount(): number;
  /**
   * Returns the value of the row at `itemIndex`, or null if the row is NULL.
   *
   * Throws a `RangeError` if `itemIndex` is negative, not an integer, or not
   * less than `itemCount`. For a slice, that is so even if the row exists in
   * the vector it was cut from.
   */
  public abstract getItem(itemIndex: number): TValue | null;
  /**
   * Returns the same as `getItem`, for an `itemIndex` that is already known to
   * be one of this vector's rows. The vectors in this package do not check it.
   */
  protected readItem(itemIndex: number): TValue | null {
    return this.getItem(itemIndex);
  }
  /**
   * Sets the row at `itemIndex`; `flush` writes it to the native vector.
   *
   * Throws a `RangeError`, and changes nothing, if `itemIndex` is negative,
   * not an integer, or not less than `itemCount`. For a slice, that is so even
   * if the row exists in the vector it was cut from.
   */
  public abstract setItem(itemIndex: number, value: TValue | null): void;
  public abstract flush(): void;
  /**
   * Returns a vector of the `length` rows starting at `offset`. It shares this
   * vector's data, so a write through either is visible to both.
   *
   * A slice that runs past the end is shortened to the rows that exist, so it
   * can have fewer than `length` rows, or none. Throws a `RangeError` if
   * `offset` or `length` is negative or not an integer.
   */
  public slice(offset: number, length: number): this {
    if (!Number.isInteger(offset) || offset < 0) {
      throw new RangeError(
        `slice offset must be a non-negative integer: ${offset}`
      );
    }
    if (!Number.isInteger(length) || length < 0) {
      throw new RangeError(
        `slice length must be a non-negative integer: ${length}`
      );
    }
    const { itemCount } = this;
    const start = Math.min(offset, itemCount);
    return this.sliceRows(start, Math.min(length, itemCount - start)) as this;
  }
  /** Implements `slice`, which ensures that all of the rows exist. */
  protected abstract sliceRows(
    offset: number,
    length: number
  ): DuckDBVector<TValue>;
  public toArray(): (TValue | null)[] {
    const items: (TValue | null)[] = [];
    for (let i = 0; i < this.itemCount; i++) {
      items.push(this.readItem(i));
    }
    return items;
  }
}
