import duckdb from '@duckdb/node-bindings';
import { createValue } from './createValue';
import { DuckDBLogicalType } from './DuckDBLogicalType';
import { DuckDBMaterializedResult } from './DuckDBMaterializedResult';
import { DuckDBPendingResult } from './DuckDBPendingResult';
import { DuckDBResult } from './DuckDBResult';
import { DuckDBResultReader } from './DuckDBResultReader';
import {
  BIGNUM,
  BIT,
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
import { DuckDBTypeId } from './DuckDBTypeId';
import { StatementType } from './enums';
import { getProperty } from './objectProperties';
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

export class DuckDBPreparedStatement {
  /** Low-level: the node-bindings `PreparedStatement`. */
  public readonly prepared_statement: duckdb.PreparedStatement;
  /** Low-level: wraps a node-bindings `PreparedStatement`. */
  constructor(prepared_statement: duckdb.PreparedStatement) {
    this.prepared_statement = prepared_statement;
  }
  public destroySync() {
    return duckdb.destroy_prepare_sync(this.prepared_statement);
  }
  /** Same as destroySync; lets `using` destroy the statement. */
  public [Symbol.dispose]() {
    this.destroySync();
  }
  public get statementType(): StatementType {
    return duckdb.prepared_statement_type(this.prepared_statement);
  }
  public get parameterCount(): number {
    return duckdb.nparams(this.prepared_statement);
  }
  public parameterName(parameterIndex: number): string {
    return duckdb.parameter_name(this.prepared_statement, parameterIndex);
  }
  public parameterTypeId(parameterIndex: number): DuckDBTypeId {
    return duckdb.param_type(
      this.prepared_statement,
      parameterIndex
    ) as number as DuckDBTypeId;
  }
  public parameterType(parameterIndex: number): DuckDBType {
    if (this.parameterTypeId(parameterIndex) === DuckDBTypeId.INVALID) {
      throw new Error('Parameter type is unavailable until a value is bound.');
    }
    return DuckDBLogicalType.create(
      duckdb.param_logical_type(this.prepared_statement, parameterIndex)
    ).asType();
  }
  public get columnCount(): number {
    return duckdb.prepared_statement_column_count(this.prepared_statement);
  }
  public columnName(columnIndex: number): string {
    return duckdb.prepared_statement_column_name(
      this.prepared_statement,
      columnIndex
    );
  }
  public columnTypeId(columnIndex: number): DuckDBTypeId {
    return duckdb.prepared_statement_column_type(
      this.prepared_statement,
      columnIndex
    ) as number as DuckDBTypeId;
  }
  public columnType(columnIndex: number): DuckDBType {
    const logicalType = DuckDBLogicalType.create(
      duckdb.prepared_statement_column_logical_type(
        this.prepared_statement,
        columnIndex
      )
    );
    if (logicalType.typeId === DuckDBTypeId.INVALID) {
      throw new Error('Column type is unavailable until execution. Read the type from the result.');
    }
    return logicalType.asType();
  }
  public clearBindings() {
    duckdb.clear_bindings(this.prepared_statement);
  }
  public parameterIndex(parameterName: string): number {
    return duckdb.bind_parameter_index(this.prepared_statement, parameterName);
  }
  public bindBoolean(parameterIndex: number, value: boolean) {
    duckdb.bind_boolean(this.prepared_statement, parameterIndex, value);
  }
  public bindTinyInt(parameterIndex: number, value: number) {
    duckdb.bind_int8(this.prepared_statement, parameterIndex, value);
  }
  public bindSmallInt(parameterIndex: number, value: number) {
    duckdb.bind_int16(this.prepared_statement, parameterIndex, value);
  }
  public bindInteger(parameterIndex: number, value: number) {
    duckdb.bind_int32(this.prepared_statement, parameterIndex, value);
  }
  public bindBigInt(parameterIndex: number, value: bigint) {
    duckdb.bind_int64(this.prepared_statement, parameterIndex, value);
  }
  public bindHugeInt(parameterIndex: number, value: bigint) {
    duckdb.bind_hugeint(this.prepared_statement, parameterIndex, value);
  }
  public bindUTinyInt(parameterIndex: number, value: number) {
    duckdb.bind_uint8(this.prepared_statement, parameterIndex, value);
  }
  public bindUSmallInt(parameterIndex: number, value: number) {
    duckdb.bind_uint16(this.prepared_statement, parameterIndex, value);
  }
  public bindUInteger(parameterIndex: number, value: number) {
    duckdb.bind_uint32(this.prepared_statement, parameterIndex, value);
  }
  public bindUBigInt(parameterIndex: number, value: bigint) {
    duckdb.bind_uint64(this.prepared_statement, parameterIndex, value);
  }
  public bindUHugeInt(parameterIndex: number, value: bigint) {
    duckdb.bind_uhugeint(this.prepared_statement, parameterIndex, value);
  }
  public bindBigNum(parameterIndex: number, value: bigint) {
    this.bindValue(parameterIndex, value, BIGNUM);
  }
  public bindDecimal(parameterIndex: number, value: DuckDBDecimalValue) {
    duckdb.bind_decimal(this.prepared_statement, parameterIndex, value);
  }
  public bindFloat(parameterIndex: number, value: number) {
    duckdb.bind_float(this.prepared_statement, parameterIndex, value);
  }
  public bindDouble(parameterIndex: number, value: number) {
    duckdb.bind_double(this.prepared_statement, parameterIndex, value);
  }
  public bindDate(parameterIndex: number, value: DuckDBDateValue) {
    duckdb.bind_date(this.prepared_statement, parameterIndex, value);
  }
  public bindTime(parameterIndex: number, value: DuckDBTimeValue) {
    duckdb.bind_time(this.prepared_statement, parameterIndex, value);
  }
  public bindTimeTZ(parameterIndex: number, value: DuckDBTimeTZValue) {
    this.bindValue(parameterIndex, value, TIMETZ);
  }
  public bindTimestamp(parameterIndex: number, value: DuckDBTimestampValue) {
    duckdb.bind_timestamp(this.prepared_statement, parameterIndex, value);
  }
  public bindTimestampTZ(
    parameterIndex: number,
    value: DuckDBTimestampTZValue
  ) {
    this.bindValue(parameterIndex, value, TIMESTAMPTZ);
  }
  public bindTimestampTZNanoseconds(
    parameterIndex: number,
    value: DuckDBTimestampTZNanosecondsValue
  ) {
    this.bindValue(parameterIndex, value, TIMESTAMPTZ_NS);
  }
  public bindTimestampSeconds(
    parameterIndex: number,
    value: DuckDBTimestampSecondsValue
  ) {
    this.bindValue(parameterIndex, value, TIMESTAMP_S);
  }
  public bindTimestampMilliseconds(
    parameterIndex: number,
    value: DuckDBTimestampMillisecondsValue
  ) {
    this.bindValue(parameterIndex, value, TIMESTAMP_MS);
  }
  public bindTimestampNanoseconds(
    parameterIndex: number,
    value: DuckDBTimestampNanosecondsValue
  ) {
    this.bindValue(parameterIndex, value, TIMESTAMP_NS);
  }
  public bindInterval(parameterIndex: number, value: DuckDBIntervalValue) {
    duckdb.bind_interval(this.prepared_statement, parameterIndex, value);
  }
  public bindVarchar(parameterIndex: number, value: string) {
    duckdb.bind_varchar(this.prepared_statement, parameterIndex, value);
  }
  public bindBlob(parameterIndex: number, value: Uint8Array) {
    duckdb.bind_blob(this.prepared_statement, parameterIndex, value);
  }
  public bindEnum(parameterIndex: number, value: string, type: DuckDBEnumType) {
    this.bindValue(parameterIndex, value, type);
  }
  public bindArray(
    parameterIndex: number,
    value: DuckDBArrayValue | readonly DuckDBValue[],
    type?: DuckDBArrayType
  ) {
    this.bindValue(
      parameterIndex,
      value instanceof DuckDBArrayValue ? value : arrayValue(value),
      type
    );
  }
  public bindList(
    parameterIndex: number,
    value: DuckDBListValue | readonly DuckDBValue[],
    type?: DuckDBListType
  ) {
    this.bindValue(
      parameterIndex,
      value instanceof DuckDBListValue ? value : listValue(value),
      type
    );
  }
  public bindStruct(
    parameterIndex: number,
    value: DuckDBStructValue | Readonly<Record<string, DuckDBValue>>,
    type?: DuckDBStructType
  ) {
    this.bindValue(
      parameterIndex,
      value instanceof DuckDBStructValue ? value : structValue(value),
      type
    );
  }
  public bindTuple(
    parameterIndex: number,
    value: DuckDBTupleValue | readonly DuckDBValue[],
    type?: DuckDBStructType
  ) {
    this.bindValue(
      parameterIndex,
      value instanceof DuckDBTupleValue ? value : tupleValue(value),
      type
    );
  }
  public bindMap(
    parameterIndex: number,
    value: DuckDBMapValue,
    type?: DuckDBMapType
  ) {
    this.bindValue(parameterIndex, value, type);
  }
  public bindUnion(
    parameterIndex: number,
    value: DuckDBUnionValue,
    type?: DuckDBUnionType
  ) {
    this.bindValue(parameterIndex, value, type);
  }
  public bindUUID(parameterIndex: number, value: DuckDBUUIDValue) {
    this.bindValue(parameterIndex, value, UUID);
  }
  public bindBit(parameterIndex: number, value: DuckDBBitValue) {
    this.bindValue(parameterIndex, value, BIT);
  }
  public bindGeometry(parameterIndex: number, value: DuckDBGeometryValue) {
    this.bindValue(parameterIndex, value, GEOMETRY);
  }
  public bindVariant(
    parameterIndex: number,
    value: DuckDBVariantValue | null
  ) {
    if (value === null) {
      this.bindNull(parameterIndex);
      return;
    }
    this.bindValue(parameterIndex, value, VARIANT);
  }
  public bindNull(parameterIndex: number) {
    duckdb.bind_null(this.prepared_statement, parameterIndex);
  }
  public bindValue(
    parameterIndex: number,
    value: DuckDBValue,
    type?: DuckDBType
  ) {
    duckdb.bind_value(
      this.prepared_statement,
      parameterIndex,
      createValue(type ? type : typeForValue(value), value)
    );
  }
  public bind(
    values: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ) {
    if (Array.isArray(values)) {
      const typesIsArray = Array.isArray(types);
      for (let i = 0; i < values.length; i++) {
        this.bindValue(i + 1, values[i], typesIsArray ? types[i] : undefined);
      }
    } else {
      const typesIsRecord = types && !Array.isArray(types);
      for (const key in values) {
        this.bindValue(
          this.parameterIndex(key),
          values[key],
          typesIsRecord ? getProperty(types, key) : undefined
        );
      }
    }
  }
  public async run(): Promise<DuckDBMaterializedResult> {
    // Read before executing: a destroy while executing lets the execute finish.
    const statementType = this.statementType;
    return new DuckDBMaterializedResult(
      await duckdb.execute_prepared(this.prepared_statement),
      statementType
    );
  }
  public async runAndRead(): Promise<DuckDBResultReader> {
    return new DuckDBResultReader(await this.run());
  }
  public async runAndReadAll(): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.run());
    await reader.readAll();
    return reader;
  }
  public async runAndReadUntil(
    targetRowCount: number
  ): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.run());
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public async stream(): Promise<DuckDBResult> {
    // Read before executing: a destroy while executing lets the execute finish.
    const statementType = this.statementType;
    return new DuckDBResult(
      await duckdb.execute_prepared_streaming(this.prepared_statement),
      statementType
    );
  }
  public async streamAndRead(): Promise<DuckDBResultReader> {
    return new DuckDBResultReader(await this.stream());
  }
  public async streamAndReadAll(): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.stream());
    await reader.readAll();
    return reader;
  }
  public async streamAndReadUntil(
    targetRowCount: number
  ): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.stream());
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public start(): DuckDBPendingResult {
    return new DuckDBPendingResult(
      duckdb.pending_prepared(this.prepared_statement),
      this.statementType
    );
  }
  public startStream(): DuckDBPendingResult {
    return new DuckDBPendingResult(
      duckdb.pending_prepared_streaming(this.prepared_statement),
      this.statementType
    );
  }
}
