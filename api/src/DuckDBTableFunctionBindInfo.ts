import duckdb from '@duckdb/node-bindings';
import { DuckDBClientContext } from './DuckDBClientContext';
import { DuckDBLogicalType } from './DuckDBLogicalType';
import { DuckDBType } from './DuckDBType';
import { readValue } from './readValue';
import { DuckDBValue } from './values';

export class DuckDBTableFunctionBindInfo {
  private readonly bind_info: duckdb.TableFunctionBindInfo;
  private cachedClientContext: DuckDBClientContext | undefined;
  /** Low-level: wraps a node-bindings `TableFunctionBindInfo`. */
  constructor(bind_info: duckdb.TableFunctionBindInfo) {
    this.bind_info = bind_info;
  }
  public get clientContext(): DuckDBClientContext {
    return this.getClientContext();
  }
  /** Returns the same object on every call. */
  public getClientContext(): DuckDBClientContext {
    this.cachedClientContext ??= new DuckDBClientContext(
      duckdb.table_function_get_client_context(this.bind_info),
    );
    return this.cachedClientContext;
  }
  public get extraInfo(): object | undefined {
    return this.getExtraInfo();
  }
  public getExtraInfo(): object | undefined {
    return duckdb.bind_get_extra_info(this.bind_info);
  }
  public get parameterCount(): number {
    return this.getParameterCount();
  }
  public getParameterCount(): number {
    return duckdb.bind_get_parameter_count(this.bind_info);
  }
  public getParameter(index: number): DuckDBValue {
    return readValue(duckdb.bind_get_parameter(this.bind_info, index));
  }
  /** Returns null if no parameter with this name was supplied. */
  public getNamedParameter(name: string): DuckDBValue | null {
    const value = duckdb.bind_get_named_parameter(this.bind_info, name);
    return value === null ? null : readValue(value);
  }
  public addResultColumn(name: string, type: DuckDBType) {
    duckdb.bind_add_result_column(
      this.bind_info,
      name,
      type.toLogicalType().logical_type,
    );
  }
  /**
   * The number of result columns already set. For a COPY FROM table
   * function, these are the target table's columns.
   */
  public get resultColumnCount(): number {
    return this.getResultColumnCount();
  }
  public getResultColumnCount(): number {
    return duckdb.table_function_bind_get_result_column_count(this.bind_info);
  }
  public getResultColumnName(columnIndex: number): string {
    return duckdb.table_function_bind_get_result_column_name(
      this.bind_info,
      columnIndex,
    );
  }
  public getResultColumnType(columnIndex: number): DuckDBType {
    return DuckDBLogicalType.create(
      duckdb.table_function_bind_get_result_column_type(
        this.bind_info,
        columnIndex,
      ),
    ).asType();
  }
  public setBindData(bindData: object) {
    duckdb.bind_set_bind_data(this.bind_info, bindData);
  }
  /**
   * Tells the optimizer how many rows the function returns. An estimate
   * (`isExact` false) is rounded down to an integer, and to at most
   * `Number.MAX_SAFE_INTEGER`; an exact cardinality must be such an integer
   * already. Throws a RangeError if the result is negative or not finite.
   */
  public setCardinality(cardinality: number, isExact: boolean) {
    if (!isExact && Number.isFinite(cardinality)) {
      cardinality = Math.min(Math.floor(cardinality), Number.MAX_SAFE_INTEGER);
    }
    duckdb.bind_set_cardinality(this.bind_info, cardinality, isExact);
  }
  public setError(error: string) {
    duckdb.bind_set_error(this.bind_info, error);
  }
}
