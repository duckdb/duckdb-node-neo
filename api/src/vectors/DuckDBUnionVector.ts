import duckdb from '@duckdb/node-bindings';
import {
  DuckDBStructType,
  DuckDBType,
  DuckDBUTinyIntType,
  DuckDBUnionType,
} from '../DuckDBType';
import {
  DuckDBUnionValue,
} from '../values';
import { DuckDBVector } from './DuckDBVector';
import { checkItemIndex } from './checkItemIndex';
import { DuckDBStructVector } from './DuckDBStructVector';

// UNION = STRUCT with first entry named "tag"
export class DuckDBUnionVector extends DuckDBVector<DuckDBUnionValue> {
  private readonly unionType: DuckDBUnionType;
  private readonly structVector: DuckDBStructVector;
  private constructor(unionType: DuckDBUnionType, structVector: DuckDBStructVector) {
    super();
    this.unionType = unionType;
    this.structVector = structVector;
  }
  protected static fromRawVector(
    unionType: DuckDBUnionType,
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBUnionVector {
    const entryNames: string[] = ['tag'];
    const entryTypes: DuckDBType[] = [DuckDBUTinyIntType.instance];
    const memberCount = unionType.memberCount;
    for (let i = 0; i < memberCount; i++) {
      entryNames.push(unionType.memberTags[i]);
      entryTypes.push(unionType.memberTypes[i]);
    }
    const structVectorType = new DuckDBStructType(entryNames, entryTypes);
    return new DuckDBUnionVector(
      unionType,
      DuckDBStructVector['fromRawVector'](structVectorType, vector, itemCount)
    );
  }
  public override get type(): DuckDBUnionType {
    return this.unionType;
  }
  public override get itemCount(): number {
    return this.structVector.itemCount;
  }
  public override getItem(itemIndex: number): DuckDBUnionValue | null {
    checkItemIndex(itemIndex, this.itemCount);
    return this.readItem(itemIndex);
  }
  protected override readItem(itemIndex: number): DuckDBUnionValue | null {
    const tagValue = this.structVector['readItemValue'](itemIndex, 0);
    if (tagValue == null) {
      return null;
    }
    const memberIndex = Number(tagValue);
    const tag = this.unionType.memberTags[memberIndex];
    const entryIndex = memberIndex + 1;
    const value = this.structVector['readItemValue'](itemIndex, entryIndex);
    return new DuckDBUnionValue(tag, value);
  }
  public override setItem(itemIndex: number, value: DuckDBUnionValue | null) {
    checkItemIndex(itemIndex, this.itemCount);
    if (value != null) {
      const memberIndex = this.unionType.memberIndexForTag(value.tag);
      // Checked before anything is written, so the row keeps its old value.
      if (memberIndex === undefined) {
        throw new Error(
          `Tag ${JSON.stringify(value.tag)} is not a member of ${this.unionType}`
        );
      }
      this.structVector.setItemValue(itemIndex, 0, memberIndex);
      const entryIndex = memberIndex + 1;
      this.structVector.setItemValue(itemIndex, entryIndex, value.value);
      for (let i = 1; i <= this.unionType.memberCount; i++) {
        if (i !== entryIndex) {
          this.structVector.setItemValue(itemIndex, i, null);
        }
      }
      this.structVector.setItemValid(itemIndex, true);
    } else {
      this.structVector.setItem(itemIndex, null);
    }
  }
  public override flush() {
    this.structVector.flush();
  }
  protected override sliceRows(
    offset: number,
    length: number
  ): DuckDBUnionVector {
    return new DuckDBUnionVector(
      this.unionType,
      this.structVector.slice(offset, length)
    );
  }
}
