import duckdb from '@duckdb/node-bindings';
import { DuckDBClientContext } from './DuckDBClientContext';

export class DuckDBCopyFunctionGlobalInitInfo {
  private readonly init_info: duckdb.CopyFunctionGlobalInitInfo;
  private cachedClientContext: DuckDBClientContext | undefined;
  /** Low-level: wraps a node-bindings `CopyFunctionGlobalInitInfo`. */
  constructor(init_info: duckdb.CopyFunctionGlobalInitInfo) {
    this.init_info = init_info;
  }
  public get clientContext(): DuckDBClientContext {
    return this.getClientContext();
  }
  /** Returns the same object on every call. */
  public getClientContext(): DuckDBClientContext {
    this.cachedClientContext ??= new DuckDBClientContext(
      duckdb.copy_function_global_init_get_client_context(this.init_info),
    );
    return this.cachedClientContext;
  }
  public get extraInfo(): object | undefined {
    return this.getExtraInfo();
  }
  public getExtraInfo(): object | undefined {
    return duckdb.copy_function_global_init_get_extra_info(this.init_info);
  }
  public get bindData(): object | undefined {
    return this.getBindData();
  }
  public getBindData(): object | undefined {
    return duckdb.copy_function_global_init_get_bind_data(this.init_info);
  }
  /**
   * The only path to write. If the target file exists, this is a temporary
   * path that DuckDB renames after finalize; with `PARTITION_BY`, a
   * generated path in the partition's directory.
   */
  public get filePath(): string {
    return this.getFilePath();
  }
  public getFilePath(): string {
    return duckdb.copy_function_global_init_get_file_path(this.init_info);
  }
  /** Sets the state shared by this file's sink and finalize calls. */
  public setGlobalState(globalState: object) {
    duckdb.copy_function_global_init_set_global_state(
      this.init_info,
      globalState,
    );
  }
  public setError(error: string) {
    duckdb.copy_function_global_init_set_error(this.init_info, error);
  }
}
