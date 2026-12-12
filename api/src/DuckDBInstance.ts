import duckdb from '@duckdb/node-bindings';
import { createConfig } from './createConfig';
import { DuckDBConnection } from './DuckDBConnection';
import type { DuckDBFileHandle } from './DuckDBFileHandle';
import { DuckDBInstanceCache } from './DuckDBInstanceCache';
import { DuckDBLogStorage } from './DuckDBLogStorage';
import { WeakRefCollection } from './WeakRefCollection';

export class DuckDBInstance {
  private readonly db: duckdb.Database;
  private readonly fileHandles = new WeakRefCollection<DuckDBFileHandle>();
  private closed = false;

  /** @internal */
  constructor(db: duckdb.Database) {
    this.db = db;
  }

  public static async create(
    path?: string,
    options?: Record<string, string>
  ): Promise<DuckDBInstance> {
    const config = createConfig(options);
    return new DuckDBInstance(await duckdb.open(path, config));
  }

  public static async fromCache(
    path?: string,
    options?: Record<string, string>
  ): Promise<DuckDBInstance> {
    return DuckDBInstanceCache.singleton.getOrCreateInstance(path, options);
  }

  public async connect(): Promise<DuckDBConnection> {
    return new DuckDBConnection(await duckdb.connect(this.db), this);
  }

  public registerLogStorage(logStorage: DuckDBLogStorage) {
    duckdb.register_log_storage(this.db, logStorage.log_storage);
  }

  /**
   * Closes the file handles opened through this instance's connections
   * first. If closing one fails, the rest are still closed, and so is the
   * instance; the first error is then thrown.
   */
  public closeSync() {
    this.closed = true;
    let firstError: unknown;
    let failed = false;
    for (const fileHandle of this.fileHandles.takeAll()) {
      try {
        fileHandle.closeSync();
      } catch (err) {
        if (!failed) {
          failed = true;
          firstError = err;
        }
      }
    }
    duckdb.close_sync(this.db);
    if (failed) {
      throw firstError;
    }
  }

  /** @internal */
  assertOpen() {
    if (this.closed) {
      throw new Error('Instance closed');
    }
  }

  /** @internal */
  trackFileHandle(fileHandle: DuckDBFileHandle) {
    this.fileHandles.add(fileHandle);
  }

  /** Same as closeSync; lets `using` close the instance. */
  public [Symbol.dispose]() {
    this.closeSync();
  }
}
