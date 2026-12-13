import duckdb from '@duckdb/node-bindings';

export class DuckDBScalarFunctionInfo {
  private readonly function_info: duckdb.ScalarFunctionInfo;
  /** Low-level: wraps a node-bindings `ScalarFunctionInfo`. */
  constructor(function_info: duckdb.ScalarFunctionInfo) {
    this.function_info = function_info;
  }
  public get bindData(): object | undefined {
    return this.getBindData();
  }
  public getBindData(): object | undefined {
    return duckdb.scalar_function_get_bind_data(this.function_info);
  }
  public get extraInfo(): object | undefined {
    return this.getExtraInfo();
  }
  public getExtraInfo(): object | undefined {
    return duckdb.scalar_function_get_extra_info(this.function_info);
  }
  public get state(): object | undefined {
    return this.getState();
  }
  public getState(): object | undefined {
    return duckdb.scalar_function_get_state(this.function_info);
  }
  public setError(error: string) {
    duckdb.scalar_function_set_error(this.function_info, error);
  }
}

/** @deprecated Renamed to DuckDBScalarFunctionInfo. */
export const DuckDBFunctionInfo = DuckDBScalarFunctionInfo;
/** @deprecated Renamed to DuckDBScalarFunctionInfo. */
export type DuckDBFunctionInfo = DuckDBScalarFunctionInfo;
