import duckdb from '@duckdb/node-bindings';
import { createConfig } from './createConfig';
import { DuckDBConnection } from './DuckDBConnection';
import { DuckDBInstanceCache } from './DuckDBInstanceCache';
import { DuckDBLogStorage } from './DuckDBLogStorage';

export class DuckDBInstance {
  /** Low-level: the node-bindings `Database`. */
  public readonly database: duckdb.Database;

  /** Low-level: wraps a node-bindings `Database`. */
  constructor(database: duckdb.Database) {
    this.database = database;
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
    return new DuckDBConnection(await duckdb.connect(this.database), this);
  }

  public registerLogStorage(logStorage: DuckDBLogStorage) {
    duckdb.register_log_storage(this.database, logStorage.log_storage);
  }

  /**
   * Closes the file handles opened through this instance's connections
   * first. If closing one fails, the rest are still closed, and so is the
   * instance; the first error is then thrown.
   */
  public closeSync() {
    duckdb.close_sync(this.database);
  }

  /** Same as closeSync; lets `using` close the instance. */
  public [Symbol.dispose]() {
    this.closeSync();
  }
}
