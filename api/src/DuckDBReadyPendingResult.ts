import duckdb from '@duckdb/node-bindings';
import {
  DuckDBPendingResult,
  DuckDBPendingResultState,
} from './DuckDBPendingResult';
import { DuckDBResult } from './DuckDBResult';

/**
 * A pending result that already has its result and no tasks to run. It has no
 * native pending result, so it must override every method that uses one.
 */
export class DuckDBReadyPendingResult extends DuckDBPendingResult {
  private readonly result: DuckDBResult;
  private executed = false;
  private destroyed = false;
  constructor(result: DuckDBResult) {
    super(undefined as unknown as duckdb.PendingResult);
    this.result = result;
  }
  public override closeSync() {
    this.destroyed = true;
  }
  public override runTask(): DuckDBPendingResultState {
    this.assertUsable();
    return DuckDBPendingResultState.RESULT_READY;
  }
  public override async getResult(): Promise<DuckDBResult> {
    this.assertUsable();
    this.executed = true;
    return this.result;
  }
  /** Throws the same errors as the bindings. */
  private assertUsable() {
    if (this.destroyed) {
      throw new Error('Pending result destroyed');
    }
    if (this.executed) {
      throw new Error('Pending result already executed');
    }
  }
}
