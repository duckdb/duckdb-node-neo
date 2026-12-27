import {
  ANY,
  ARRAY,
  BIGINT,
  BIT,
  BLOB,
  BOOLEAN,
  DATE,
  DECIMAL,
  DOUBLE,
  DuckDBType,
  GEOMETRY,
  HUGEINT,
  INTEGER,
  INTERVAL,
  LIST,
  MAP,
  SQLNULL,
  STRUCT,
  TIME,
  TIME_NS,
  TIMESTAMP,
  TIMESTAMP_MS,
  TIMESTAMP_NS,
  TIMESTAMP_S,
  TIMESTAMPTZ,
  TIMESTAMPTZ_NS,
  TIMETZ,
  TUPLE,
  UNION,
  UUID,
  VARCHAR,
  VARIANT,
} from './DuckDBType';
import { setProperty } from './objectProperties';
import {
  DuckDBArrayValue,
  DuckDBBitValue,
  DuckDBBlobValue,
  DuckDBDateValue,
  DuckDBDecimalValue,
  DuckDBGeometryValue,
  DuckDBIntervalValue,
  DuckDBListValue,
  DuckDBMapValue,
  DuckDBStructValue,
  DuckDBTimeNSValue,
  DuckDBTimestampMillisecondsValue,
  DuckDBTimestampNanosecondsValue,
  DuckDBTimestampSecondsValue,
  DuckDBTimestampTZValue,
  DuckDBTimestampTZNanosecondsValue,
  DuckDBTimestampValue,
  DuckDBTimeTZValue,
  DuckDBTimeValue,
  DuckDBTupleValue,
  DuckDBUnionValue,
  DuckDBUUIDValue,
  DuckDBValue,
  DuckDBVariantValue,
} from './values';

export function typeForValue(value: DuckDBValue): DuckDBType {
  if (value === null) {
    return SQLNULL;
  } else {
    switch (typeof value) {
      case 'boolean':
        return BOOLEAN;
      case 'number':
        if (Number.isInteger(value)) {
          if (value >= -2_147_483_648 && value <= 2_147_483_647) {
            return INTEGER;
          }
          return BIGINT;
        } else {
          return DOUBLE;
        }
      case 'bigint':
        return HUGEINT;
      case 'string':
        return VARCHAR;
      case 'object':
        if (value instanceof DuckDBArrayValue) {
          return ARRAY(typeForValue(value.items[0]), value.items.length);
        } else if (value instanceof DuckDBBitValue) {
          return BIT;
        } else if (value instanceof DuckDBBlobValue) {
          return BLOB;
        } else if (value instanceof DuckDBDateValue) {
          return DATE;
        } else if (value instanceof DuckDBDecimalValue) {
          return DECIMAL(value.width, value.scale);
        } else if (value instanceof DuckDBGeometryValue) {
          return GEOMETRY;
        } else if (value instanceof DuckDBIntervalValue) {
          return INTERVAL;
        } else if (value instanceof DuckDBListValue) {
          return LIST(typeForValue(value.items[0]));
        } else if (value instanceof DuckDBMapValue) {
          if (value.entries.length === 0) {
            // An empty map carries no entries to infer key/value types from.
            // Mirror the empty-list path (LIST(ANY)) so createValue raises the
            // same "Cannot create maps with key type of ANY" error, instead of
            // a cryptic "Cannot read properties of undefined (reading 'key')".
            return MAP(ANY, ANY);
          }
          return MAP(
            typeForValue(value.entries[0].key),
            typeForValue(value.entries[0].value)
          );
        } else if (value instanceof DuckDBStructValue) {
          const entryTypes: Record<string, DuckDBType> = {};
          for (const key in value.entries) {
            setProperty(entryTypes, key, typeForValue(value.entries[key]));
          }
          return STRUCT(entryTypes);
        } else if (value instanceof DuckDBTimestampMillisecondsValue) {
          return TIMESTAMP_MS;
        } else if (value instanceof DuckDBTimestampNanosecondsValue) {
          return TIMESTAMP_NS;
        } else if (value instanceof DuckDBTimestampSecondsValue) {
          return TIMESTAMP_S;
        } else if (value instanceof DuckDBTimestampTZValue) {
          return TIMESTAMPTZ;
        } else if (value instanceof DuckDBTimestampTZNanosecondsValue) {
          return TIMESTAMPTZ_NS;
        } else if (value instanceof DuckDBTimestampValue) {
          return TIMESTAMP;
        } else if (value instanceof DuckDBTimeTZValue) {
          return TIMETZ;
        } else if (value instanceof DuckDBTimeValue) {
          return TIME;
        } else if (value instanceof DuckDBTimeNSValue) {
          return TIME_NS;
        } else if (value instanceof DuckDBTupleValue) {
          return TUPLE(value.items.map(typeForValue));
        } else if (value instanceof DuckDBUnionValue) {
          return UNION({ [value.tag]: typeForValue(value.value) });
        } else if (value instanceof DuckDBUUIDValue) {
          return UUID;
        } else if (value instanceof DuckDBVariantValue) {
          return VARIANT;
        }
        break;
    }
  }
  return ANY;
}
