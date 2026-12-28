import { DuckDBType } from '../DuckDBType';
import { DuckDBTypeId } from '../DuckDBTypeId';

/**
 * Whether flushing a slice of a vector of this type writes every row of the
 * vector, not just the slice's. This is so for a LIST, MAP or VARIANT, whose
 * rows share child vectors that a flush rebuilds, and for any type that
 * contains one.
 */
export function flushesWholeVector(type: DuckDBType): boolean {
  switch (type.typeId) {
    case DuckDBTypeId.LIST:
    case DuckDBTypeId.MAP:
    case DuckDBTypeId.VARIANT:
      return true;
    case DuckDBTypeId.ARRAY:
      return flushesWholeVector(type.valueType);
    case DuckDBTypeId.STRUCT:
      return type.entryTypes.some(flushesWholeVector);
    case DuckDBTypeId.UNION:
      return type.memberTypes.some(flushesWholeVector);
    default:
      return false;
  }
}
