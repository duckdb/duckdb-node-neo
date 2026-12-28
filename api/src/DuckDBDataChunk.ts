import duckdb from '@duckdb/node-bindings';
import { DuckDBType } from './DuckDBType';
import { DuckDBValueConverter } from './DuckDBValueConverter';
import { ToDuckDBValueConverter } from './ToDuckDBValueConverter';
import { DuckDBVector } from './DuckDBVector';
import { getProperty, setProperty } from './objectProperties';
import { DuckDBValue } from './values';
import { createDuckDBVector } from './vectors/vectorRegistry';

export class DuckDBDataChunk {
  /** Low-level: the node-bindings `DataChunk`. */
  public readonly chunk: duckdb.DataChunk;
  private readonly vectors: DuckDBVector[] = [];
  /** Low-level: wraps a node-bindings `DataChunk`. */
  constructor(chunk: duckdb.DataChunk) {
    this.chunk = chunk;
  }
  public static create(
    types: readonly DuckDBType[],
    rowCount?: number
  ): DuckDBDataChunk {
    let chunk: DuckDBDataChunk;
    try {
      chunk = new DuckDBDataChunk(
        duckdb.create_data_chunk(
          types.map((t) => t.toLogicalType().logical_type)
        )
      );
    } catch (cause) {
      // The binding knows the chunk was refused but not which type did it, so
      // name them here. Zero columns is a legitimate chunk, so there is
      // nothing to check on the way out; only the refusal is an error.
      throw new Error(
        `Cannot create a data chunk with these column types: ${types.join(', ')}`,
        { cause }
      );
    }
    if (rowCount != undefined) {
      chunk.rowCount = rowCount;
    }
    return chunk;
  }
  /**
   * Empties the chunk and frees its strings. `getColumnVector` returns new
   * vectors afterwards; ones got before the reset return stale values, and
   * empty strings for strings longer than twelve bytes.
   *
   * Throws for a scalar function's input chunk or a copy function's sink
   * input chunk.
   */
  public reset() {
    duckdb.data_chunk_reset(this.chunk);
    this.vectors.length = 0;
  }
  public get columnCount(): number {
    return duckdb.data_chunk_get_column_count(this.chunk);
  }
  public get rowCount(): number {
    return duckdb.data_chunk_get_size(this.chunk);
  }
  public set rowCount(count: number) {
    const maxRowCount = duckdb.vector_size();
    if (count > maxRowCount) {
      throw new Error(`A data chunk cannot have more than ${maxRowCount} rows`);
    }
    duckdb.data_chunk_set_size(this.chunk, count);
    // Cached vectors were built for the previous row count, so they are the
    // wrong size now. This matters most for a table function's output chunk,
    // which arrives empty and is sized by the function on every call.
    this.vectors.length = 0;
  }
  /**
   * Refuses a column count that does not match the chunk's.
   *
   * A short array would leave the remaining vectors never written and never
   * flushed while the chunk reports a non-zero row count, and reading or
   * appending it then crashes the process instead of raising.
   */
  private assertColumnCount(count: number) {
    const columnCount = this.columnCount;
    if (count !== columnCount) {
      throw new Error(
        `Provided number of columns (${count}) does not match chunk column count (${columnCount})`
      );
    }
  }
  public getColumnVector(columnIndex: number): DuckDBVector {
    if (this.vectors[columnIndex]) {
      return this.vectors[columnIndex];
    }
    const vector = createDuckDBVector(
      duckdb.data_chunk_get_vector(this.chunk, columnIndex),
      this.rowCount
    );
    this.vectors[columnIndex] = vector;
    return vector;
  }
  public visitColumnValues(
    columnIndex: number,
    visitValue: (
      value: DuckDBValue,
      rowIndex: number,
      columnIndex: number,
      type: DuckDBType
    ) => void
  ) {
    const vector = this.getColumnVector(columnIndex);
    const type = vector.type;
    for (let rowIndex = 0; rowIndex < vector.itemCount; rowIndex++) {
      visitValue(vector['readItem'](rowIndex), rowIndex, columnIndex, type);
    }
  }
  public appendColumnValues(columnIndex: number, values: DuckDBValue[]) {
    this.visitColumnValues(columnIndex, (value) => values.push(value));
  }
  public getColumnValues(columnIndex: number): DuckDBValue[] {
    const values: DuckDBValue[] = [];
    this.appendColumnValues(columnIndex, values);
    return values;
  }
  public convertColumnValues<T>(
    columnIndex: number,
    converter: DuckDBValueConverter<T>
  ): (T | null)[] {
    const convertedValues: (T | null)[] = [];
    this.visitColumnValues(columnIndex, (value, _r, _c, type) =>
      convertedValues.push(converter(value, type, converter))
    );
    return convertedValues;
  }
  public setColumnValues(columnIndex: number, values: readonly DuckDBValue[]) {
    const vector = this.getColumnVector(columnIndex);
    if (vector.itemCount !== values.length) {
      throw new Error(`number of values must equal chunk row count`);
    }
    for (let i = 0; i < values.length; i++) {
      vector.setItem(i, values[i]);
    }
    vector.flush();
  }
  /**
   * `setColumnValues` with each value converted on the way in: the write
   * counterpart of `convertColumnValues`.
   *
   * The column's type comes from its vector, so the converter is the only
   * thing the caller supplies.
   */
  public setColumnValuesConverted<T>(
    columnIndex: number,
    values: readonly (T | null)[],
    converter: ToDuckDBValueConverter<T>
  ) {
    const vector = this.getColumnVector(columnIndex);
    if (vector.itemCount !== values.length) {
      throw new Error(`number of values must equal chunk row count`);
    }
    const { type } = vector;
    try {
      for (let i = 0; i < values.length; i++) {
        vector.setItem(i, converter(values[i] as T, type, converter));
      }
    } catch (cause) {
      throw new Error(`Failed to set column ${columnIndex} (${type})`, {
        cause,
      });
    }
    vector.flush();
  }
  public visitColumns(
    visitColumn: (
      column: DuckDBValue[],
      columnIndex: number,
      type: DuckDBType
    ) => void
  ) {
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      visitColumn(
        this.getColumnValues(columnIndex),
        columnIndex,
        this.getColumnVector(columnIndex).type
      );
    }
  }
  public appendToColumns(columns: (DuckDBValue[] | undefined)[]) {
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      let column = columns[columnIndex];
      if (!column) {
        column = [];
        columns[columnIndex] = column;
      }
      this.appendColumnValues(columnIndex, column);
    }
  }
  public getColumns(): DuckDBValue[][] {
    const columns: DuckDBValue[][] = [];
    this.visitColumns((column) => columns.push(column));
    return columns;
  }
  public convertColumns<T>(converter: DuckDBValueConverter<T>): (T | null)[][] {
    const convertedColumns: (T | null)[][] = [];
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      convertedColumns.push(this.convertColumnValues(columnIndex, converter));
    }
    return convertedColumns;
  }
  public setColumns(columns: readonly (readonly DuckDBValue[])[]) {
    this.assertColumnCount(columns.length);
    if (columns.length > 0) {
      this.rowCount = columns[0].length;
    }
    for (let columnIndex = 0; columnIndex < columns.length; columnIndex++) {
      this.setColumnValues(columnIndex, columns[columnIndex]);
    }
  }
  /**
   * `setColumns` with each value converted on the way in: the write
   * counterpart of `convertColumns`.
   */
  public setColumnsConverted<T>(
    columns: readonly (readonly (T | null)[])[],
    converter: ToDuckDBValueConverter<T>
  ) {
    this.assertColumnCount(columns.length);
    if (columns.length > 0) {
      this.rowCount = columns[0].length;
    }
    for (let columnIndex = 0; columnIndex < columns.length; columnIndex++) {
      this.setColumnValuesConverted(
        columnIndex,
        columns[columnIndex],
        converter
      );
    }
  }
  public appendToColumnsObject(
    columnNames: readonly string[],
    columnsObject: Record<string, DuckDBValue[] | undefined>
  ) {
    const columnCount = this.columnCount;
    if (columnNames.length !== columnCount) {
      throw new Error(
        `Provided number of column names (${columnNames.length}) does not match column count (${this.columnCount})`
      );
    }
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      const columnName = columnNames[columnIndex];
      let columnValues = getProperty(columnsObject, columnName);
      if (!columnValues) {
        columnValues = [];
        setProperty(columnsObject, columnName, columnValues);
      }
      this.appendColumnValues(columnIndex, columnValues);
    }
  }
  public getColumnsObject(
    columnNames: readonly string[]
  ): Record<string, DuckDBValue[]> {
    const columnsObject: Record<string, DuckDBValue[]> = {};
    this.appendToColumnsObject(columnNames, columnsObject);
    return columnsObject;
  }
  public visitColumnMajor(
    visitValue: (
      value: DuckDBValue,
      rowIndex: number,
      columnIndex: number,
      type: DuckDBType
    ) => void
  ) {
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      this.visitColumnValues(columnIndex, visitValue);
    }
  }
  public visitRowValues(
    rowIndex: number,
    visitValue: (
      value: DuckDBValue,
      rowIndex: number,
      columnIndex: number,
      type: DuckDBType
    ) => void
  ) {
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      const vector = this.getColumnVector(columnIndex);
      visitValue(vector.getItem(rowIndex), rowIndex, columnIndex, vector.type);
    }
  }
  public appendRowValues(rowIndex: number, values: DuckDBValue[]) {
    this.visitRowValues(rowIndex, (value) => values.push(value));
  }
  public getRowValues(rowIndex: number): DuckDBValue[] {
    const values: DuckDBValue[] = [];
    this.appendRowValues(rowIndex, values);
    return values;
  }
  public convertRowValues<T>(
    rowIndex: number,
    converter: DuckDBValueConverter<T>
  ): (T | null)[] {
    const convertedValues: (T | null)[] = [];
    this.visitRowValues(rowIndex, (value, _, columnIndex) =>
      convertedValues.push(
        converter(value, this.getColumnVector(columnIndex).type, converter)
      )
    );
    return convertedValues;
  }
  public visitRows(visitRow: (row: DuckDBValue[], rowIndex: number) => void) {
    const rowCount = this.rowCount;
    for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      visitRow(this.getRowValues(rowIndex), rowIndex);
    }
  }
  public appendToRows(rows: DuckDBValue[][]) {
    this.visitRows((row) => rows.push(row));
  }
  public getRows(): DuckDBValue[][] {
    const rows: DuckDBValue[][] = [];
    this.appendToRows(rows);
    return rows;
  }
  public convertRows<T>(converter: DuckDBValueConverter<T>): (T | null)[][] {
    const convertedRows: (T | null)[][] = [];
    const rowCount = this.rowCount;
    for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      convertedRows.push(this.convertRowValues(rowIndex, converter));
    }
    return convertedRows;
  }
  public setRows(rows: readonly (readonly DuckDBValue[])[]) {
    this.rowCount = rows.length;
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      const vector = this.getColumnVector(columnIndex);
      for (let rowIndex = 0; rowIndex < rows.length; rowIndex++) {
        vector.setItem(rowIndex, rows[rowIndex][columnIndex]);
      }
      vector.flush();
    }
  }
  /**
   * `setRows` with each value converted on the way in: the write counterpart
   * of `convertRows`.
   *
   * Each column's type comes from its vector, so the converter is the only
   * thing the caller supplies.
   */
  public setRowsConverted<T>(
    rows: readonly (readonly (T | null)[])[],
    converter: ToDuckDBValueConverter<T>
  ) {
    this.rowCount = rows.length;
    const columnCount = this.columnCount;
    for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
      const vector = this.getColumnVector(columnIndex);
      const { type } = vector;
      // Wrapped per column rather than per value: a conversion failure names
      // the column it came from without a try/catch in the inner loop.
      try {
        for (let rowIndex = 0; rowIndex < rows.length; rowIndex++) {
          vector.setItem(
            rowIndex,
            converter(rows[rowIndex][columnIndex] as T, type, converter)
          );
        }
      } catch (cause) {
        throw new Error(`Failed to set column ${columnIndex} (${type})`, {
          cause,
        });
      }
      vector.flush();
    }
  }
  public appendToRowObjects(
    columnNames: readonly string[],
    rowObjects: Record<string, DuckDBValue>[]
  ) {
    const columnCount = this.columnCount;
    if (columnNames.length !== columnCount) {
      throw new Error(
        `Provided number of column names (${columnNames.length}) does not match column count (${this.columnCount})`
      );
    }
    const rowCount = this.rowCount;
    for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      let rowObject: Record<string, DuckDBValue> = {};
      this.visitRowValues(rowIndex, (value, _, columnIndex) => {
        setProperty(rowObject, columnNames[columnIndex], value);
      });
      rowObjects.push(rowObject);
    }
  }
  public getRowObjects(columnNames: readonly string[]) {
    const rowObjects: Record<string, DuckDBValue>[] = [];
    this.appendToRowObjects(columnNames, rowObjects);
    return rowObjects;
  }
  public visitRowMajor(
    visitValue: (
      value: DuckDBValue,
      rowIndex: number,
      columnIndex: number,
      type: DuckDBType
    ) => void
  ) {
    const rowCount = this.rowCount;
    const columnCount = this.columnCount;
    for (let rowIndex = 0; rowIndex < rowCount; rowIndex++) {
      for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
        const vector = this.getColumnVector(columnIndex);
        visitValue(
          vector.getItem(rowIndex),
          rowIndex,
          columnIndex,
          vector.type
        );
      }
    }
  }
}
