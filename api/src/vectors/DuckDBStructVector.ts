import duckdb from '@duckdb/node-bindings';
import {
  DuckDBStructType,
} from '../DuckDBType';
import { getProperty, setProperty } from '../objectProperties';
import {
  DuckDBStructValue,
  DuckDBValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBValidity } from './DuckDBValidity';
import { flushesWholeVector } from './flushesWholeVector';
import { createDuckDBVector } from './vectorRegistry';

export class DuckDBStructVector extends DuckDBVector<DuckDBStructValue> {
  private readonly parent: DuckDBStructVector | null;
  private readonly structType: DuckDBStructType;
  private readonly _itemCount: number;
  private readonly entryVectors: readonly DuckDBVector[];
  private readonly validity: DuckDBValidity;
  private readonly vector: duckdb.Vector;
  private constructor(
    parent: DuckDBStructVector | null,
    structType: DuckDBStructType,
    itemCount: number,
    entryVectors: readonly DuckDBVector[],
    validity: DuckDBValidity,
    vector: duckdb.Vector
  ) {
    super();
    this.parent = parent;
    this.structType = structType;
    this._itemCount = itemCount;
    this.entryVectors = entryVectors;
    this.validity = validity;
    this.vector = vector;
  }
  protected static fromRawVector(
    structType: DuckDBStructType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBStructVector {
    const entryCount = structType.entryCount;
    const entryVectors: DuckDBVector[] = [];
    for (let i = 0; i < entryCount; i++) {
      const child_vector = duckdb.struct_vector_get_child(vector, i);
      entryVectors.push(
        createDuckDBVector(child_vector, itemCount, structType.entryTypes[i])
      );
    }
    const validity = DuckDBValidity.fromVector(vector, itemCount);
    return new DuckDBStructVector(
      null,
      structType,
      itemCount,
      entryVectors,
      validity,
      vector
    );
  }
  public override get type(): DuckDBStructType {
    return this.structType;
  }
  public override get itemCount(): number {
    return this._itemCount;
  }
  public override getItem(itemIndex: number): DuckDBStructValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBStructValue | null {
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    const entries: { [name: string]: DuckDBValue } = {};
    const entryCount = this.structType.entryCount;
    for (let i = 0; i < entryCount; i++) {
      setProperty(
        entries,
        this.structType.entryNames[i],
        this.entryVectors[i]['readItem'](itemIndex)
      );
    }
    return new DuckDBStructValue(entries);
  }
  /**
   * Returns the value of one entry of the row at `itemIndex`, or null if the
   * row or the entry is NULL.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public getItemValue(
    itemIndex: number,
    entryIndex: number
  ): DuckDBValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItemValue(itemIndex, entryIndex);
  }
  /** `getItemValue` for an `itemIndex` that is already checked. */
  private readItemValue(
    itemIndex: number,
    entryIndex: number
  ): DuckDBValue | null {
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    return this.entryVectors[entryIndex]['readItem'](itemIndex);
  }
  /**
   * Returns the underlying child vector for entry `index`. Useful for
   * callers that want direct access to a child's flat backing storage
   * (e.g. when decoding a physical-layout type that overlays a STRUCT).
   */
  public entryVectorAt(index: number): DuckDBVector {
    return this.entryVectors[index];
  }
  /**
   * Returns whether the top-level row at `itemIndex` is non-NULL. Useful
   * for callers overlaying a logical type on a STRUCT vector that need to
   * distinguish a SQL-NULL row from a row whose children just happen to
   * be NULL.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public isItemValid(itemIndex: number): boolean {
    checkItemIndex(itemIndex, this.itemCount);
    return this.validity.itemValid(itemIndex);
  }
  /**
   * Sets whether the top-level row at `itemIndex` is non-NULL, leaving its
   * entries as they are. Useful with `setItemValue`, which sets one entry
   * and does not change the row's validity.
   *
   * To write NULL, use `setItem(itemIndex, null)`, which also sets the
   * entries to NULL. DuckDB can still read the entries of a NULL row.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public setItemValid(itemIndex: number, valid: boolean) {
    checkItemIndex(itemIndex, this.itemCount);
    this.validity.setItemValid(itemIndex, valid);
  }
  public override setItem(itemIndex: number, value: DuckDBStructValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    if (value != null) {
      const entryCount = this.structType.entryCount;
      for (let i = 0; i < entryCount; i++) {
        this.entryVectors[i].setItem(
          itemIndex,
          getProperty(value.entries, this.structType.entryNames[i]) ?? null
        );
      }
      this.validity.setItemValid(itemIndex, true);
    } else {
      const entryCount = this.structType.entryCount;
      for (let i = 0; i < entryCount; i++) {
        this.entryVectors[i].setItem(itemIndex, null);
      }
      this.validity.setItemValid(itemIndex, false);
    }
  }
  /**
   * Sets one entry of the row at `itemIndex`, leaving the row's other entries
   * and its validity as they are.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public setItemValue(
    itemIndex: number,
    entryIndex: number,
    value: DuckDBValue
  ) {
    return this.entryVectors[entryIndex].setItem(itemIndex, value);
  }
  /**
   * Writes the values set with `setItem` to the native vector. Flushing a
   * slice writes only its own rows, unless an entry is or contains a LIST,
   * MAP or VARIANT; then it flushes the whole vector.
   */
  public override flush() {
    if (this.parent && flushesWholeVector(this.structType)) {
      this.parent.flush();
      return;
    }
    for (const entryVector of this.entryVectors) {
      entryVector.flush();
    }
    this.validity.flush(this.vector);
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBStructVector {
    return new DuckDBStructVector(
      this,
      this.structType,
      length,
      this.entryVectors.map((entryVector) => entryVector.slice(offset, length)),
      this.validity.slice(offset, length),
      this.vector
    );
  }
}
