import duckdb from '@duckdb/node-bindings';
import {
  DuckDBDecimalType,
} from '../DuckDBType';
import {
  DuckDBDecimalValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBValidity } from './DuckDBValidity';
import {
  getDecimal128,
  getInt128,
  scaledValueForColumn,
  setInt128,
  vectorData,
} from './dataAccessors';

export class DuckDBDecimal128Vector extends DuckDBVector<DuckDBDecimalValue> {
  private readonly decimalType: DuckDBDecimalType;
  private readonly dataView: DataView;
  private readonly validity: DuckDBValidity;
  private readonly vector: duckdb.Vector;
  /** This vector's first row in the native vector; nonzero for a slice. */
  private readonly itemOffset: number;
  private readonly _itemCount: number;
  private constructor(
    decimalType: DuckDBDecimalType,
    dataView: DataView,
    validity: DuckDBValidity,
    vector: duckdb.Vector,
    itemCount: number,
    itemOffset = 0
  ) {
    super();
    this.itemOffset = itemOffset;
    this.decimalType = decimalType;
    this.dataView = dataView;
    this.validity = validity;
    this.vector = vector;
    this._itemCount = itemCount;
  }
  protected static fromRawVector(
    decimalType: DuckDBDecimalType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBDecimal128Vector {
    const data = vectorData(vector, itemCount * 16);
    const dataView = new DataView(
      data.buffer,
      data.byteOffset,
      data.byteLength
    );
    const validity = DuckDBValidity.fromVector(vector, itemCount);
    return new DuckDBDecimal128Vector(
      decimalType,
      dataView,
      validity,
      vector,
      itemCount
    );
  }
  public override get type(): DuckDBDecimalType {
    return this.decimalType;
  }
  public override get itemCount(): number {
    return this._itemCount;
  }
  public override getItem(itemIndex: number): DuckDBDecimalValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBDecimalValue | null {
    return this.validity.itemValid(itemIndex)
      ? getDecimal128(this.dataView, itemIndex * 16, this.decimalType)
      : null;
  }
  /**
   * Returns the row's unscaled integer, or null if the row is NULL: for a scale
   * of 1, 2.5 is 25.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public getScaledValue(itemIndex: number): bigint | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.validity.itemValid(itemIndex)
      ? getInt128(this.dataView, itemIndex * 16)
      : null;
  }
  public override setItem(itemIndex: number, value: DuckDBDecimalValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    if (value != null) {
      setInt128(
        this.dataView,
        itemIndex * 16,
        scaledValueForColumn(value, this.decimalType)
      );
      this.validity.setItemValid(itemIndex, true);
    } else {
      this.validity.setItemValid(itemIndex, false);
    }
  }
  public override flush() {
    duckdb.copy_data_to_vector(
      this.vector,
      this.itemOffset * 16,
      this.dataView.buffer as ArrayBuffer,
      this.dataView.byteOffset,
      this.dataView.byteLength
    );
    this.validity.flush(this.vector);
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBDecimal128Vector {
    return new DuckDBDecimal128Vector(
      this.decimalType,
      new DataView(
        this.dataView.buffer,
        this.dataView.byteOffset + offset * 16,
        length * 16
      ),
      this.validity.slice(offset, length),
      this.vector,
      length,
      this.itemOffset + offset
    );
  }
}
