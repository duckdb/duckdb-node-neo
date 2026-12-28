import duckdb from '@duckdb/node-bindings';
import {
  DuckDBArrayType,
} from '../DuckDBType';
import {
  DuckDBArrayValue,
  DuckDBValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBValidity } from './DuckDBValidity';
import { flushesWholeVector } from './flushesWholeVector';
import { createDuckDBVector } from './vectorRegistry';

export class DuckDBArrayVector extends DuckDBVector<DuckDBArrayValue> {
  private readonly parent: DuckDBArrayVector | null;
  private readonly arrayType: DuckDBArrayType;
  private readonly validity: DuckDBValidity;
  private readonly vector: duckdb.Vector;
  private readonly childData: DuckDBVector;
  private readonly _itemCount: number;
  private constructor(
    parent: DuckDBArrayVector | null,
    arrayType: DuckDBArrayType,
    validity: DuckDBValidity,
    vector: duckdb.Vector,
    childData: DuckDBVector,
    itemCount: number
  ) {
    super();
    this.parent = parent;
    this.arrayType = arrayType;
    this.validity = validity;
    this.vector = vector;
    this.childData = childData;
    this._itemCount = itemCount;
  }
  protected static fromRawVector(
    arrayType: DuckDBArrayType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBArrayVector {
    const validity = DuckDBValidity.fromVector(vector, itemCount);
    const child_vector = duckdb.array_vector_get_child(vector);
    const childItemsPerArray =
      DuckDBArrayVector.itemSize(arrayType) * arrayType.length;
    const childData = createDuckDBVector(
      child_vector,
      itemCount * childItemsPerArray,
      arrayType.valueType
    );
    return new DuckDBArrayVector(
      null,
      arrayType,
      validity,
      vector,
      childData,
      itemCount
    );
  }
  private static itemSize(arrayType: DuckDBArrayType): number {
    if (arrayType.valueType instanceof DuckDBArrayType) {
      return DuckDBArrayVector.itemSize(arrayType.valueType);
    } else {
      return 1;
    }
  }
  public override get type(): DuckDBArrayType {
    return this.arrayType;
  }
  public override get itemCount(): number {
    return this._itemCount;
  }
  public override getItem(itemIndex: number): DuckDBArrayValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBArrayValue | null {
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    // Read the elements directly: slicing the child for each row is slower.
    const startIndex = itemIndex * this.arrayType.length;
    const items: DuckDBValue[] = [];
    for (let i = 0; i < this.arrayType.length; i++) {
      items.push(this.childData['readItem'](startIndex + i));
    }
    return new DuckDBArrayValue(items);
  }
  public override setItem(itemIndex: number, value: DuckDBArrayValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    if (value != null) {
      const startIndex = itemIndex * this.arrayType.length;
      for (let i = 0; i < this.arrayType.length; i++) {
        this.childData.setItem(startIndex + i, value.items[i]);
      }
      this.validity.setItemValid(itemIndex, true);
    } else {
      const startIndex = itemIndex * this.arrayType.length;
      for (let i = 0; i < this.arrayType.length; i++) {
        this.childData.setItem(startIndex + i, null);
      }
      this.validity.setItemValid(itemIndex, false);
    }
  }
  /**
   * Writes the values set with `setItem` to the native vector. Flushing a
   * slice writes only its own rows, unless its items are or contain a LIST,
   * MAP or VARIANT; then it flushes the whole vector.
   */
  public override flush() {
    if (this.parent && flushesWholeVector(this.arrayType)) {
      this.parent.flush();
      return;
    }
    this.childData.flush();
    this.validity.flush(this.vector);
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBArrayVector {
    return new DuckDBArrayVector(
      this,
      this.arrayType,
      this.validity.slice(offset, length),
      this.vector,
      this.childData.slice(
        offset * this.arrayType.length,
        length * this.arrayType.length
      ),
      length
    );
  }
}
