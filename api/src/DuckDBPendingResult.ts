import duckdb from '@duckdb/node-bindings';
import { createResult } from './createResult';
import { DuckDBResult } from './DuckDBResult';
import { DuckDBResultReader } from './DuckDBResultReader';
import { StatementType } from './enums';
import { sleep } from './sleep';

// Values match similar enum in C API.
export enum DuckDBPendingResultState {
  RESULT_READY = 0,
  RESULT_NOT_READY = 1,
  NO_TASKS_AVAILABLE = 3,
}

export class DuckDBPendingResult {
  private readonly pending_result: duckdb.PendingResult;
  private readonly preparedStatementType: StatementType | undefined;
  /**
   * Low-level: wraps a node-bindings `PendingResult`. `preparedStatementType`
   * is passed on to the result; see `DuckDBResult`.
   */
  constructor(
    pending_result: duckdb.PendingResult,
    preparedStatementType?: StatementType
  ) {
    this.pending_result = pending_result;
    this.preparedStatementType = preparedStatementType;
  }
  /**
   * Destroys the pending result. On DuckDB 2.0, a pending result whose result
   * has not been gotten blocks its connection from starting another statement
   * until it is closed.
   *
   * Running tasks or getting the result afterwards throws. If getting the
   * result is in flight, the pending result is destroyed once it finishes; the
   * result it returns is unaffected. Closing again does nothing.
   */
  public closeSync() {
    duckdb.destroy_pending_sync(this.pending_result);
  }
  /** Same as closeSync; lets `using` close the pending result. */
  public [Symbol.dispose]() {
    this.closeSync();
  }
  /**
   * Runs one task on this thread, and returns the state of the result.
   *
   * Throws if the query fails, or once getting the result has started.
   */
  public runTask(): DuckDBPendingResultState {
    const pending_state = duckdb.pending_execute_task(this.pending_result);
    switch (pending_state) {
      case duckdb.PendingState.RESULT_READY:
        return DuckDBPendingResultState.RESULT_READY;
      case duckdb.PendingState.RESULT_NOT_READY:
        return DuckDBPendingResultState.RESULT_NOT_READY;
      case duckdb.PendingState.ERROR:
        throw new Error(
          `Failure running pending result task: ${duckdb.pending_error(
            this.pending_result
          )}`
        );
      case duckdb.PendingState.NO_TASKS_AVAILABLE:
        return DuckDBPendingResultState.NO_TASKS_AVAILABLE;
      default:
        throw new Error(`Unexpected pending state: ${pending_state}`);
    }
  }
  /**
   * Runs tasks until the result is ready. Rejects if the query fails, or if
   * getting the result has started.
   */
  public async runAllTasks(): Promise<void> {
    while (this.runTask() !== DuckDBPendingResultState.RESULT_READY) {
      await sleep(1);
    }
  }
  /**
   * Gets the result. Runs any remaining tasks first, unless the result is
   * streaming: then they run as its rows are read, and a query that fails can
   * reject there instead of here.
   *
   * The result can be gotten once, by this method or one of the `read` methods,
   * whether or not that succeeds. Getting it again rejects.
   */
  public async getResult(): Promise<DuckDBResult> {
    return createResult(
      await duckdb.execute_pending(this.pending_result),
      this.preparedStatementType
    );
  }
  public async read(): Promise<DuckDBResultReader> {
    return new DuckDBResultReader(await this.getResult());
  }
  public async readAll(): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.getResult());
    await reader.readAll();
    return reader;
  }
  public async readUntil(targetRowCount: number): Promise<DuckDBResultReader> {
    const reader = new DuckDBResultReader(await this.getResult());
    await reader.readUntil(targetRowCount);
    return reader;
  }
}
