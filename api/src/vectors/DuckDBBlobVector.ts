import duckdb from '@duckdb/node-bindings';
import {
  DuckDBBlobType,
} from '../DuckDBType';
import {
  DuckDBBlobValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBValidity } from './DuckDBValidity';
import {
  getBuffer,
  getStringBytes,
  vectorData,
} from './dataAccessors';

export class DuckDBBlobVector extends DuckDBVector<DuckDBBlobValue> {
  private readonly dataView: DataView;
  private readonly validity: DuckDBValidity;
  private readonly vector: duckdb.Vector;
  private readonly itemOffset: number;
  private readonly _itemCount: number;
  // Indexed from the root vector's first row, so a slice shares these with
  // its parent: a write through either is visible to both.
  private readonly itemCache: (DuckDBBlobValue | null | undefined)[];
  private readonly itemCacheDirty: boolean[];
  private constructor(
    dataView: DataView,
    validity: DuckDBValidity,
    vector: duckdb.Vector,
    itemOffset: number,
    itemCount: number,
    itemCache: (DuckDBBlobValue | null | undefined)[] = [],
    itemCacheDirty: boolean[] = []
  ) {
    super();
    this.dataView = dataView;
    this.validity = validity;
    this.vector = vector;
    this.itemOffset = itemOffset;
    this._itemCount = itemCount;
    this.itemCache = itemCache;
    this.itemCacheDirty = itemCacheDirty;
  }
  protected static fromRawVector(
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBBlobVector {
    const data = vectorData(vector, itemCount * 16);
    const dataView = new DataView(
      data.buffer,
      data.byteOffset,
      data.byteLength
    );
    const validity = DuckDBValidity.fromVector(vector, itemCount);
    return new DuckDBBlobVector(dataView, validity, vector, 0, itemCount);
  }
  public override get type(): DuckDBBlobType {
    return DuckDBBlobType.instance;
  }
  public override get itemCount(): number {
    return this._itemCount;
  }
  public override getItem(itemIndex: number): DuckDBBlobValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBBlobValue | null {
    const cachedItem = this.itemCache[this.itemOffset + itemIndex];
    if (cachedItem !== undefined) {
      return cachedItem;
    }
    if (!this.validity.itemValid(itemIndex)) {
      return null;
    }
    const bytes = getBuffer(
      this.dataView,
      itemIndex * 16,
      this.vector,
      this.itemOffset + itemIndex
    );
    return bytes ? new DuckDBBlobValue(bytes) : null;
  }
  /**
   * Returns the raw bytes for the item at `itemIndex`, or null if the item
   * is SQL NULL. Avoids the `Buffer.from(...)` copy that `getItem` does.
   *
   * The returned `Uint8Array` is a view into a copy of the vector's
   * string_t data for inline payloads (≤12 bytes); for larger payloads
   * it's a fresh allocation returned by the native bindings. Treat the
   * result as read-only either way.
   *
   * Throws a `RangeError` if there is no row at `itemIndex`.
   */
  public getItemBytes(itemIndex: number): Uint8Array | null {
    checkItemIndex(itemIndex, this.itemCount);
    const cachedItem = this.itemCache[this.itemOffset + itemIndex];
    if (cachedItem !== undefined) {
      return cachedItem?.bytes ?? null;
    }
    return this.validity.itemValid(itemIndex)
      ? getStringBytes(
          this.dataView,
          itemIndex * 16,
          this.vector,
          this.itemOffset + itemIndex
        )
      : null;
  }
  public override setItem(itemIndex: number, value: DuckDBBlobValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    this.itemCache[this.itemOffset + itemIndex] = value;
    this.validity.setItemValid(itemIndex, value != null);
    this.itemCacheDirty[this.itemOffset + itemIndex] = true;
  }
  public override flush() {
    for (let itemIndex = 0; itemIndex < this._itemCount; itemIndex++) {
      if (this.itemCacheDirty[this.itemOffset + itemIndex]) {
        const cachedItem = this.itemCache[this.itemOffset + itemIndex];
        if (cachedItem !== undefined && cachedItem !== null) {
          duckdb.vector_assign_string_element_len(
            this.vector,
            this.itemOffset + itemIndex,
            cachedItem.bytes
          );
        }
        this.itemCacheDirty[this.itemOffset + itemIndex] = false;
      }
    }
    this.validity.flush(this.vector);
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBBlobVector {
    return new DuckDBBlobVector(
      new DataView(
        this.dataView.buffer,
        this.dataView.byteOffset + offset * 16,
        length * 16
      ),
      this.validity.slice(offset, length),
      this.vector,
      this.itemOffset + offset,
      length,
      this.itemCache,
      this.itemCacheDirty
    );
  }
}
