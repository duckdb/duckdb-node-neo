import duckdb from '@duckdb/node-bindings';
import { DuckDBClientContext } from './DuckDBClientContext';
import { DuckDBLogicalType } from './DuckDBLogicalType';
import { DuckDBType } from './DuckDBType';
import { readValue } from './readValue';
import { DuckDBValue } from './values';

export class DuckDBCopyFunctionBindInfo {
  private readonly bind_info: duckdb.CopyFunctionBindInfo;
  private cachedClientContext: DuckDBClientContext | undefined;
  /** Low-level: wraps a node-bindings `CopyFunctionBindInfo`. */
  constructor(bind_info: duckdb.CopyFunctionBindInfo) {
    this.bind_info = bind_info;
  }
  public get clientContext(): DuckDBClientContext {
    return this.getClientContext();
  }
  /** Returns the same object on every call. */
  public getClientContext(): DuckDBClientContext {
    this.cachedClientContext ??= new DuckDBClientContext(
      duckdb.copy_function_bind_get_client_context(this.bind_info),
    );
    return this.cachedClientContext;
  }
  public get extraInfo(): object | undefined {
    return this.getExtraInfo();
  }
  public getExtraInfo(): object | undefined {
    return duckdb.copy_function_bind_get_extra_info(this.bind_info);
  }
  public get columnCount(): number {
    return this.getColumnCount();
  }
  public getColumnCount(): number {
    return duckdb.copy_function_bind_get_column_count(this.bind_info);
  }
  public getColumnType(columnIndex: number): DuckDBType {
    return DuckDBLogicalType.create(
      duckdb.copy_function_bind_get_column_type(this.bind_info, columnIndex),
    ).asType();
  }
  public get columnTypes(): DuckDBType[] {
    return this.getColumnTypes();
  }
  public getColumnTypes(): DuckDBType[] {
    const count = this.getColumnCount();
    const types: DuckDBType[] = [];
    for (let i = 0; i < count; i++) {
      types.push(this.getColumnType(i));
    }
    return types;
  }
  /**
   * A STRUCT keyed by upper-cased option name, or null with no options. A
   * parenthesized list of values is a LIST, or a DuckDBTupleValue if their
   * types differ.
   */
  public get options(): DuckDBValue {
    return this.getOptions();
  }
  public getOptions(): DuckDBValue {
    return readValue(duckdb.copy_function_bind_get_options(this.bind_info));
  }
  public setBindData(bindData: object) {
    duckdb.copy_function_bind_set_bind_data(this.bind_info, bindData);
  }
  public setError(error: string) {
    duckdb.copy_function_bind_set_error(this.bind_info, error);
  }
}
