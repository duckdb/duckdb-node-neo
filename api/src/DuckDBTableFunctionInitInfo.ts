import duckdb from '@duckdb/node-bindings';

export class DuckDBTableFunctionInitInfo {
  private readonly init_info: duckdb.TableFunctionInitInfo;
  /** Low-level: wraps a node-bindings `TableFunctionInitInfo`. */
  constructor(init_info: duckdb.TableFunctionInitInfo) {
    this.init_info = init_info;
  }
  public get extraInfo(): object | undefined {
    return this.getExtraInfo();
  }
  public getExtraInfo(): object | undefined {
    return duckdb.init_get_extra_info(this.init_info);
  }
  public get bindData(): object | undefined {
    return this.getBindData();
  }
  public getBindData(): object | undefined {
    return duckdb.init_get_bind_data(this.init_info);
  }
  /**
   * The number of projected columns, which are the result columns DuckDB asks
   * for. They include any used only in a filter. With projection pushdown, the
   * output chunk has only these columns, in the order `getColumnIndexes` returns.
   * Without it, the output chunk has every result column, and the projected
   * columns can include some the query doesn't use, such as the rest of a view's.
   */
  public get columnCount(): number {
    return this.getColumnCount();
  }
  public getColumnCount(): number {
    return duckdb.init_get_column_count(this.init_info);
  }
  /** The index, among the bound result columns, of the given projected column. */
  public getColumnIndex(columnIndex: number): number {
    return duckdb.init_get_column_index(this.init_info, columnIndex);
  }
  /** All projected column indexes, in order. */
  public getColumnIndexes(): number[] {
    const count = this.getColumnCount();
    const indexes: number[] = [];
    for (let i = 0; i < count; i++) {
      indexes.push(this.getColumnIndex(i));
    }
    return indexes;
  }
  public setInitData(initData: object) {
    duckdb.init_set_init_data(this.init_info, initData);
  }
  /**
   * Sets how many threads can run the function at once. Throws a RangeError
   * unless it is an integer from 0 to 4294967295.
   */
  public setMaxThreads(maxThreads: number) {
    duckdb.init_set_max_threads(this.init_info, maxThreads);
  }
  public setError(error: string) {
    duckdb.init_set_error(this.init_info, error);
  }
}
