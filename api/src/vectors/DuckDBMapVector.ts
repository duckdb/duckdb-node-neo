import duckdb from '@duckdb/node-bindings';
import {
  DuckDBListType,
  DuckDBMapType,
  DuckDBStructType,
} from '../DuckDBType';
import {
  DuckDBMapEntry,
  DuckDBMapValue,
  DuckDBStructValue,
  listValue,
  structValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBListVector } from './DuckDBListVector';
import { DuckDBStructVector } from './DuckDBStructVector';

// MAP = LIST(STRUCT(key KEY_TYPE, value VALUE_TYPE))
export class DuckDBMapVector extends DuckDBVector<DuckDBMapValue> {
  private readonly mapType: DuckDBMapType;
  private readonly listVector: DuckDBListVector;
  // The LIST child vector only reflects writes after flush. Share the entries
  // handed to the LIST across slices, indexed from the root vector's first row.
  private readonly pendingEntries: (DuckDBStructValue[] | undefined)[];
  private readonly itemOffset: number;
  private constructor(
    mapType: DuckDBMapType,
    listVector: DuckDBListVector,
    pendingEntries: (DuckDBStructValue[] | undefined)[] = [],
    itemOffset = 0
  ) {
    super();
    this.mapType = mapType;
    this.listVector = listVector;
    this.pendingEntries = pendingEntries;
    this.itemOffset = itemOffset;
  }
  protected static fromRawVector(
    mapType: DuckDBMapType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBMapVector {
    const listVectorType = new DuckDBListType(
      new DuckDBStructType(
        ['key', 'value'],
        [mapType.keyType, mapType.valueType]
      )
    );
    return new DuckDBMapVector(
      mapType,
      DuckDBListVector['fromRawVector'](listVectorType, vector, itemCount)
    );
  }
  public override get type(): DuckDBMapType {
    return this.mapType;
  }
  public override get itemCount(): number {
    return this.listVector.itemCount;
  }
  public override getItem(itemIndex: number): DuckDBMapValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBMapValue | null {
    const pending = this.pendingEntries[this.itemOffset + itemIndex];
    if (pending) {
      return new DuckDBMapValue(
        pending.map(({ entries }) => ({ key: entries.key, value: entries.value }))
      );
    }
    if (!this.listVector['readItemValid'](itemIndex)) {
      return null;
    }
    const { childVector } = this.listVector;
    if (!(childVector instanceof DuckDBStructVector)) {
      throw new Error('child of map list vector is not a struct');
    }
    // Read the entries directly: slicing the child for each row is slower.
    // The entry of a row that was never set can point past the child's end.
    const start = this.listVector['readEntryOffset'](itemIndex);
    const end = Math.min(
      start + this.listVector['readEntryLength'](itemIndex),
      childVector.itemCount
    );
    const entries: DuckDBMapEntry[] = [];
    for (let i = start; i < end; i++) {
      const key = childVector['readItemValue'](i, 0);
      const value = childVector['readItemValue'](i, 1);
      entries.push({ key, value });
    }
    return new DuckDBMapValue(entries);
  }
  public override setItem(itemIndex: number, value: DuckDBMapValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    const entries = value?.entries.map((entry) =>
      structValue({ key: entry.key, value: entry.value })
    );
    this.listVector.setItem(itemIndex, entries ? listValue(entries) : null);
    this.pendingEntries[this.itemOffset + itemIndex] = entries;
  }
  public override flush() {
    this.listVector.flush();
    this.pendingEntries.length = 0;
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBMapVector {
    return new DuckDBMapVector(
      this.mapType,
      this.listVector.slice(offset, length),
      this.pendingEntries,
      this.itemOffset + offset
    );
  }
}
