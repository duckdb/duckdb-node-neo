import duckdb from '@duckdb/node-bindings';
import { createValue } from './createValue';
import { DuckDBConnection } from './DuckDBConnection';
import { DuckDBDataChunk } from './DuckDBDataChunk';
import { DuckDBLogicalType } from './DuckDBLogicalType';
import {
  BIGNUM,
  BIT,
  DECIMAL,
  DuckDBArrayType,
  DuckDBEnumType,
  DuckDBListType,
  DuckDBMapType,
  DuckDBStructType,
  DuckDBType,
  DuckDBUnionType,
  GEOMETRY,
  TIMESTAMP_MS,
  TIMESTAMP_NS,
  TIMESTAMP_S,
  TIMESTAMPTZ,
  TIMESTAMPTZ_NS,
  TIMETZ,
  UUID,
  VARIANT,
} from './DuckDBType';
import { typeForValue } from './typeForValue';
import {
  arrayValue,
  DuckDBArrayValue,
  DuckDBBitValue,
  DuckDBDateValue,
  DuckDBDecimalValue,
  DuckDBGeometryValue,
  DuckDBIntervalValue,
  DuckDBListValue,
  DuckDBMapValue,
  DuckDBStructValue,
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
  listValue,
  structValue,
  tupleValue,
} from './values';

export class DuckDBAppender {
  public readonly connection: DuckDBConnection;
  private readonly appender: duckdb.Appender;
  /** Low-level: wraps a node-bindings `Appender` created on `connection`. */
  constructor(connection: DuckDBConnection, appender: duckdb.Appender) {
    this.connection = connection;
    this.appender = appender;
  }
  public closeSync() {
    duckdb.appender_close_sync(this.appender);
  }
  /**
   * Same as closeSync, so `using` flushes and closes the appender. That holds
   * when the scope exits because of an error too: the rows appended before
   * the error end up in the table. For all-or-nothing, catch the error, call
   * `clear()`, and rethrow. A flush that itself fails while the scope is
   * unwinding from an error arrives together with that error as a
   * `SuppressedError`.
   */
  public [Symbol.dispose]() {
    this.closeSync();
  }
  public flushSync() {
    duckdb.appender_flush_sync(this.appender);
  }
  public clear() {
    duckdb.appender_clear(this.appender);
  }
  public get columnCount(): number {
    return duckdb.appender_column_count(this.appender);
  }
  public columnType(columnIndex: number): DuckDBType {
    return DuckDBLogicalType.create(
      duckdb.appender_column_type(this.appender, columnIndex)
    ).asType();
  }
  public endRow() {
    duckdb.appender_end_row(this.appender);
  }
  public appendDefault() {
    duckdb.append_default(this.appender);
  }
  public appendBoolean(value: boolean) {
    duckdb.append_bool(this.appender, value);
  }
  public appendTinyInt(value: number) {
    duckdb.append_int8(this.appender, value);
  }
  public appendSmallInt(value: number) {
    duckdb.append_int16(this.appender, value);
  }
  public appendInteger(value: number) {
    duckdb.append_int32(this.appender, value);
  }
  public appendBigInt(value: bigint) {
    duckdb.append_int64(this.appender, value);
  }
  public appendHugeInt(value: bigint) {
    duckdb.append_hugeint(this.appender, value);
  }
  public appendUTinyInt(value: number) {
    duckdb.append_uint8(this.appender, value);
  }
  public appendUSmallInt(value: number) {
    duckdb.append_uint16(this.appender, value);
  }
  public appendUInteger(value: number) {
    duckdb.append_uint32(this.appender, value);
  }
  public appendUBigInt(value: bigint) {
    duckdb.append_uint64(this.appender, value);
  }
  public appendUHugeInt(value: bigint) {
    duckdb.append_uhugeint(this.appender, value);
  }
  public appendDecimal(value: DuckDBDecimalValue) {
    // The width and scale of the DECIMAL type here aren't actually used.
    this.appendValue(value, DECIMAL(value.width, value.scale));
  }
  public appendFloat(value: number) {
    duckdb.append_float(this.appender, value);
  }
  public appendDouble(value: number) {
    duckdb.append_double(this.appender, value);
  }
  public appendDate(value: DuckDBDateValue) {
    duckdb.append_date(this.appender, value);
  }
  public appendTime(value: DuckDBTimeValue) {
    duckdb.append_time(this.appender, value);
  }
  public appendTimeTZ(value: DuckDBTimeTZValue) {
    this.appendValue(value, TIMETZ);
  }
  public appendTimestamp(value: DuckDBTimestampValue) {
    duckdb.append_timestamp(this.appender, value);
  }
  public appendTimestampTZ(value: DuckDBTimestampTZValue) {
    this.appendValue(value, TIMESTAMPTZ);
  }
  public appendTimestampTZNanoseconds(value: DuckDBTimestampTZNanosecondsValue) {
    this.appendValue(value, TIMESTAMPTZ_NS);
  }
  public appendTimestampSeconds(value: DuckDBTimestampSecondsValue) {
    this.appendValue(value, TIMESTAMP_S);
  }
  public appendTimestampMilliseconds(value: DuckDBTimestampMillisecondsValue) {
    this.appendValue(value, TIMESTAMP_MS);
  }
  public appendTimestampNanoseconds(value: DuckDBTimestampNanosecondsValue) {
    this.appendValue(value, TIMESTAMP_NS);
  }
  public appendInterval(value: DuckDBIntervalValue) {
    duckdb.append_interval(this.appender, value);
  }
  public appendVarchar(value: string) {
    duckdb.append_varchar(this.appender, value);
  }
  public appendBlob(value: Uint8Array) {
    duckdb.append_blob(this.appender, value);
  }
  public appendEnum(value: string, type: DuckDBEnumType) {
    this.appendValue(value, type);
  }
  public appendList(
    value: DuckDBListValue | readonly DuckDBValue[],
    type?: DuckDBListType
  ) {
    this.appendValue(
      value instanceof DuckDBListValue ? value : listValue(value),
      type
    );
  }
  public appendStruct(
    value: DuckDBStructValue | Readonly<Record<string, DuckDBValue>>,
    type?: DuckDBStructType
  ) {
    this.appendValue(
      value instanceof DuckDBStructValue ? value : structValue(value),
      type
    );
  }
  public appendTuple(
    value: DuckDBTupleValue | readonly DuckDBValue[],
    type?: DuckDBStructType
  ) {
    this.appendValue(
      value instanceof DuckDBTupleValue ? value : tupleValue(value),
      type
    );
  }
  public appendMap(value: DuckDBMapValue, type?: DuckDBMapType) {
    this.appendValue(value, type);
  }
  public appendArray(
    value: DuckDBArrayValue | readonly DuckDBValue[],
    type?: DuckDBArrayType
  ) {
    this.appendValue(
      value instanceof DuckDBArrayValue ? value : arrayValue(value),
      type
    );
  }
  public appendUnion(value: DuckDBUnionValue, type?: DuckDBUnionType) {
    this.appendValue(value, type);
  }
  public appendUUID(value: DuckDBUUIDValue) {
    this.appendValue(value, UUID);
  }
  public appendBit(value: DuckDBBitValue) {
    this.appendValue(value, BIT);
  }
  public appendGeometry(value: DuckDBGeometryValue) {
    this.appendValue(value, GEOMETRY);
  }
  public appendBigNum(value: bigint) {
    this.appendValue(value, BIGNUM);
  }
  public appendVariant(value: DuckDBVariantValue | null) {
    if (value === null) {
      this.appendNull();
      return;
    }
    this.appendValue(value, VARIANT);
  }
  public appendNull() {
    duckdb.append_null(this.appender);
  }
  public appendValue(value: DuckDBValue, type?: DuckDBType) {
    duckdb.append_value(
      this.appender,
      createValue(type ? type : typeForValue(value), value)
    );
  }
  public appendDataChunk(dataChunk: DuckDBDataChunk) {
    duckdb.append_data_chunk(this.appender, dataChunk.chunk);
  }
}
