import duckdb from '@duckdb/node-bindings';
import {
  DuckDBStructType,
} from '../DuckDBType';
import {
  DuckDBTupleValue,
  DuckDBValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBValidity } from './DuckDBValidity';
import { flushesWholeVector } from './flushesWholeVector';
import { createDuckDBVector } from './vectorRegistry';

/**
 * A vector of a tuple type: a STRUCT whose entry names are all empty (see
 * `DuckDBStructType.isTuple`). Items are `DuckDBTupleValue`s.
 */
export class DuckDBTupleVector extends DuckDBVector<DuckDBTupleValue> {
  private readonly parent: DuckDBTupleVector | null;
  private readonly tupleType: DuckDBStructType;
  private readonly _itemCount: number;
  private readonly entryVectors: readonly DuckDBVector[];
  private readonly validity: DuckDBValidity;
  private readonly vector: duckdb.Vector;
  private constructor(
    parent: DuckDBTupleVector | null,
    tupleType: DuckDBStructType,
    itemCount: number,
    entryVectors: readonly DuckDBVector[],
    validity: DuckDBValidity,
    vector: duckdb.Vector
  ) {
    super();
    this.parent = parent;
    this.tupleType = tupleType;
    this._itemCount = itemCount;
    this.entryVectors = entryVectors;
    this.validity = validity;
    this.vector = vector;
  }
  protected static fromRawVector(
    tupleType: DuckDBStructType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBTupleVector {
    const entryCount = tupleType.entryCount;
    const entryVectors: DuckDBVector[] = [];
    for (let i = 0; i < entryCount; i++) {
      const child_vector = duckdb.struct_vector_get_child(vector, i);
      entryVectors.push(
        createDuckDBVector(child_vector, itemCount, tupleType.entryTypes[i])
      );
    }
    const validity = DuckDBValidity.fromVector(vector, itemCount);
    return new DuckDBTupleVector(
      null,
      tupleType,
      itemCount,
      entryVectors,
      validity,
      vector
    );
  }
  public override get type(): DuckDBStructType {
    return this.tupleType;
  }
  public override get itemCount(): number {
    return this._itemCount;
  }
  public override getItem(itemIndex: number): DuckDBTupleValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBTupleValue | null {
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    return new DuckDBTupleValue(
      this.entryVectors.map((entryVector) => entryVector['readItem'](itemIndex))
    );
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
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    return this.entryVectors[entryIndex]['readItem'](itemIndex);
  }
  public override setItem(itemIndex: number, value: DuckDBTupleValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    if (value != null) {
      if (!(value instanceof DuckDBTupleValue)) {
        throw new Error(`Expected DuckDBTupleValue for ${this.tupleType}`);
      }
      const entryCount = this.tupleType.entryCount;
      if (value.items.length !== entryCount) {
        throw new Error(
          `Expected ${entryCount} items for ${this.tupleType}, got ${value.items.length}`
        );
      }
      for (let i = 0; i < entryCount; i++) {
        this.entryVectors[i].setItem(itemIndex, value.items[i]);
      }
      this.validity.setItemValid(itemIndex, true);
    } else {
      for (const entryVector of this.entryVectors) {
        entryVector.setItem(itemIndex, null);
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
    if (this.parent && flushesWholeVector(this.tupleType)) {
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
  ): DuckDBTupleVector {
    return new DuckDBTupleVector(
      this,
      this.tupleType,
      length,
      this.entryVectors.map((entryVector) => entryVector.slice(offset, length)),
      this.validity.slice(offset, length),
      this.vector
    );
  }
}
