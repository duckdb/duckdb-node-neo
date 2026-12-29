import duckdb, { Value } from '@duckdb/node-bindings';
import { DuckDBType } from './DuckDBType';
import { DuckDBTypeId } from './DuckDBTypeId';
import { typeForValue } from './typeForValue';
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

/**
 * Casts a value to the given type. DuckDB casts the items of a list to its item
 * type, so this creates a list holding the value, and returns that item.
 */
function castValue(type: DuckDBType, value: Value): Value {
  const listValue = duckdb.create_list_value(
    type.toLogicalType().logical_type,
    [value]
  );
  return duckdb.get_list_child(listValue, 0);
}

export function createValue(type: DuckDBType, input: DuckDBValue): Value {
  if (input === null) {
    return duckdb.create_null_value();
  }
  const { typeId } = type;
  switch (typeId) {
    case DuckDBTypeId.BOOLEAN:
      if (typeof input === 'boolean') {
        return duckdb.create_bool(input);
      }
      throw new Error(`input is not a boolean`);
    case DuckDBTypeId.TINYINT:
      if (typeof input === 'number') {
        return duckdb.create_int8(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.SMALLINT:
      if (typeof input === 'number') {
        return duckdb.create_int16(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.INTEGER:
      if (typeof input === 'number') {
        return duckdb.create_int32(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.BIGINT:
      if (typeof input === 'bigint' || typeof input === 'number') {
        return duckdb.create_int64(BigInt(input));
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.UTINYINT:
      if (typeof input === 'number') {
        return duckdb.create_uint8(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.USMALLINT:
      if (typeof input === 'number') {
        return duckdb.create_uint16(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.UINTEGER:
      if (typeof input === 'number') {
        return duckdb.create_uint32(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.UBIGINT:
      if (typeof input === 'bigint' || typeof input === 'number') {
        return duckdb.create_uint64(BigInt(input));
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.FLOAT:
      if (typeof input === 'number') {
        return duckdb.create_float(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.DOUBLE:
      if (typeof input === 'number') {
        return duckdb.create_double(input);
      }
      throw new Error(`input is not a number`);
    case DuckDBTypeId.TIMESTAMP:
      if (input instanceof DuckDBTimestampValue) {
        return duckdb.create_timestamp(input);
      }
      throw new Error(`input is not a DuckDBTimestampValue`);
    case DuckDBTypeId.DATE:
      if (input instanceof DuckDBDateValue) {
        return duckdb.create_date(input);
      }
      throw new Error(`input is not a DuckDBDateValue`);
    case DuckDBTypeId.TIME:
      if (input instanceof DuckDBTimeValue) {
        return duckdb.create_time(input);
      }
      throw new Error(`input is not a DuckDBTimeValue`);
    case DuckDBTypeId.INTERVAL:
      if (input instanceof DuckDBIntervalValue) {
        return duckdb.create_interval(input);
      }
      throw new Error(`input is not a DuckDBIntervalValue`);
    case DuckDBTypeId.HUGEINT:
      if (typeof input === 'bigint') {
        return duckdb.create_hugeint(input);
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.UHUGEINT:
      if (typeof input === 'bigint') {
        return duckdb.create_uhugeint(input);
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.VARCHAR:
      if (typeof input === 'string') {
        return duckdb.create_varchar(input);
      }
      throw new Error(`input is not a string`);
    case DuckDBTypeId.BLOB:
      if (input instanceof DuckDBBlobValue) {
        return duckdb.create_blob(input.bytes);
      }
      throw new Error(`input is not a DuckDBBlobValue`);
    case DuckDBTypeId.DECIMAL:
      if (input instanceof DuckDBDecimalValue) {
        return duckdb.create_decimal(input);
      }
      throw new Error(`input is not a DuckDBDecimalValue`);
    case DuckDBTypeId.TIMESTAMP_S:
      if (input instanceof DuckDBTimestampSecondsValue) {
        return duckdb.create_timestamp_s(input);
      }
      throw new Error(`input is not a DuckDBTimestampSecondsValue`);
    case DuckDBTypeId.TIMESTAMP_MS:
      if (input instanceof DuckDBTimestampMillisecondsValue) {
        return duckdb.create_timestamp_ms(input);
      }
      throw new Error(`input is not a DuckDBTimestampMillisecondsValue`);
    case DuckDBTypeId.TIMESTAMP_NS:
      if (input instanceof DuckDBTimestampNanosecondsValue) {
        return duckdb.create_timestamp_ns(input);
      }
      throw new Error(`input is not a DuckDBTimestampNanosecondsValue`);
    case DuckDBTypeId.ENUM:
      if (typeof input === 'string') {
        return duckdb.create_enum_value(
          type.toLogicalType().logical_type,
          type.indexForValue(input)
        );
      }
      throw new Error(`input is not a string`);
    case DuckDBTypeId.LIST:
      if (input instanceof DuckDBListValue) {
        if (type.valueType.typeId === DuckDBTypeId.ANY) {
          throw new Error(
            'Cannot create lists with item type of ANY. Specify a specific type.'
          );
        }
        return duckdb.create_list_value(
          type.valueType.toLogicalType().logical_type,
          input.items.map((item) => createValue(type.valueType, item))
        );
      }
      throw new Error(`input is not a DuckDBListValue`);
    case DuckDBTypeId.STRUCT:
      if (type.isTuple) {
        if (input instanceof DuckDBTupleValue) {
          if (
            type.entryTypes.find(
              (entryType) => entryType.typeId === DuckDBTypeId.ANY
            )
          ) {
            throw new Error(
              'Cannot create tuples with an entry type of ANY. Specify a specific type.'
            );
          }
          if (input.items.length !== type.entryCount) {
            throw new Error(
              `Expected ${type.entryCount} items for ${type}, got ${input.items.length}`
            );
          }
          return duckdb.create_struct_value(
            type.toLogicalType().logical_type,
            input.items.map((item, i) => createValue(type.entryTypes[i], item))
          );
        }
        throw new Error(`input is not a DuckDBTupleValue`);
      }
      if (input instanceof DuckDBStructValue) {
        if (
          type.entryTypes.find(
            (entryType) => entryType.typeId === DuckDBTypeId.ANY
          )
        ) {
          throw new Error(
            'Cannot create structs with an entry type of ANY. Specify a specific type.'
          );
        }
        // Pair entries by name rather than positionally so that
        // `structValue({b: 'x', a: 1})` against `STRUCT({a: INTEGER, b:
        // VARCHAR})` doesn't silently mispair when the value's insertion
        // order differs from the type's declared field order.
        return duckdb.create_struct_value(
          type.toLogicalType().logical_type,
          type.entryNames.map((name, i) => {
            if (!Object.hasOwn(input.entries, name)) {
              throw new Error(
                `STRUCT entry '${name}' is missing from input`
              );
            }
            return createValue(type.entryTypes[i], input.entries[name]);
          })
        );
      }
      throw new Error(`input is not a DuckDBStructValue`);
    case DuckDBTypeId.MAP:
      if (input instanceof DuckDBMapValue) {
        if (type.keyType.typeId === DuckDBTypeId.ANY) {
          throw new Error(
            'Cannot create maps with key type of ANY. Specify a specific type.'
          );
        }
        if (type.valueType.typeId === DuckDBTypeId.ANY) {
          throw new Error(
            'Cannot create maps with value type of ANY. Specify a specific type.'
          );
        }
        return duckdb.create_map_value(
          type.toLogicalType().logical_type,
          input.entries.map((entry) => createValue(type.keyType, entry.key)),
          input.entries.map((entry) => createValue(type.valueType, entry.value))
        );
      }
      throw new Error(`input is not a DuckDBMapValue`);
    case DuckDBTypeId.ARRAY:
      if (input instanceof DuckDBArrayValue) {
        if (type.valueType.typeId === DuckDBTypeId.ANY) {
          throw new Error(
            'Cannot create arrays with item type of ANY. Specify a specific type.'
          );
        }
        return duckdb.create_array_value(
          type.valueType.toLogicalType().logical_type,
          input.items.map((item) => createValue(type.valueType, item))
        );
      }
      throw new Error(`input is not a DuckDBArrayValue`);
    case DuckDBTypeId.UUID:
      if (input instanceof DuckDBUUIDValue) {
        return duckdb.create_uuid(input.toUint128());
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.UNION:
      if (input instanceof DuckDBUnionValue) {
        const tagIndex = type.memberIndexForTag(input.tag);
        const memberType = type.memberTypes[tagIndex];
        if (!memberType) {
          throw new Error(
            `Tag ${JSON.stringify(input.tag)} is not a member of ${type}`
          );
        }
        if (memberType.typeId === DuckDBTypeId.ANY) {
          throw new Error('Cannot create union values with type of ANY.');
        }
        // DuckDB requires the value's type to be exactly the member's type.
        // `createValue` can return another type, such as SQLNULL for NULL or
        // BLOB for GEOMETRY.
        let memberValue = createValue(memberType, input.value);
        try {
          memberValue = castValue(memberType, memberValue);
        } catch {
          // DuckDB doesn't give the reason; the error caught here only says
          // that a list could not be created.
          throw new Error(
            `Failed to cast the value of UNION member ${JSON.stringify(input.tag)} to ${memberType}`
          );
        }
        return duckdb.create_union_value(
          type.toLogicalType().logical_type,
          tagIndex,
          memberValue
        );
      }
      throw new Error(`input is not a DuckDBUnionValue`);
    case DuckDBTypeId.BIT:
      if (input instanceof DuckDBBitValue) {
        return duckdb.create_bit(input.data);
      }
      throw new Error(`input is not a DuckDBBitValue`);
    case DuckDBTypeId.TIME_TZ:
      if (input instanceof DuckDBTimeTZValue) {
        return duckdb.create_time_tz_value(input);
      }
      throw new Error(`input is not a DuckDBTimeTZValue`);
    case DuckDBTypeId.TIMESTAMP_TZ:
      if (input instanceof DuckDBTimestampTZValue) {
        return duckdb.create_timestamp_tz(input);
      }
      throw new Error(`input is not a DuckDBTimestampTZValue`);
    case DuckDBTypeId.TIMESTAMP_TZ_NS:
      if (input instanceof DuckDBTimestampTZNanosecondsValue) {
        return duckdb.create_timestamp_tz_ns(input);
      }
      throw new Error(`input is not a DuckDBTimestampTZNanosecondsValue`);
    case DuckDBTypeId.ANY:
      throw new Error(
        `Cannot create values of type ANY. Specify a specific type.`
      );
    case DuckDBTypeId.BIGNUM:
      if (typeof input === 'bigint') {
        return duckdb.create_bignum(input);
      }
      throw new Error(`input is not a bigint`);
    case DuckDBTypeId.SQLNULL:
      throw new Error(
        `Cannot create non-null values of type SQLNULL. Specify a specific type.`
      );
    case DuckDBTypeId.STRING_LITERAL:
      throw new Error(`Cannot create values of type STRING_LITERAL.`);
    case DuckDBTypeId.INTEGER_LITERAL:
      throw new Error(`Cannot create values of type INTEGER_LITERAL.`);
    case DuckDBTypeId.TIME_NS:
      if (input instanceof DuckDBTimeNSValue) {
        return duckdb.create_time_ns(input);
      }
      throw new Error(`input is not a DuckDBTimeNSValue`);
    case DuckDBTypeId.GEOMETRY:
      if (input instanceof DuckDBGeometryValue) {
        // The C API cannot create GEOMETRY values, so this creates a BLOB
        // of the WKB bytes, which DuckDB casts to GEOMETRY where the
        // target type is known.
        return duckdb.create_blob(input.bytes);
      }
      throw new Error(`input is not a DuckDBGeometryValue`);
    case DuckDBTypeId.VARIANT: {
      // VARIANT has no direct create primitive in the C API; DuckDB
      // implicitly casts from any compatible type when the target column
      // or parameter is VARIANT. Recurse on the input's natural type so
      // we hand DuckDB a Value it can cast.
      //
      // If the input is a DuckDBVariantValue, prefer its embedded `.type`
      // (set by the decoder from the on-disk variant tag) so heterogeneous
      // content round-trips faithfully. Fall back to `typeForValue` when
      // no type hint is attached. The recursion is wrapped so a
      // mismatched wrapper (e.g. `variantValue('hello', INTEGER)`)
      // surfaces a VARIANT-flavored error rather than a confusing
      // `input is not a number` from a sibling case.
      const inner =
        input instanceof DuckDBVariantValue ? input.value : input;
      const innerType =
        input instanceof DuckDBVariantValue && input.type
          ? input.type
          : typeForValue(inner);
      try {
        return createValue(innerType, inner);
      } catch (err) {
        throw new Error(
          `Failed to create VARIANT value (inner type ${innerType}): ${
            (err as Error).message
          }`
        );
      }
    }
    default:
      throw new Error(`unrecognized type id ${typeId}`);
  }
}
