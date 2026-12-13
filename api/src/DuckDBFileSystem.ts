import duckdb from '@duckdb/node-bindings';
import type { DuckDBClientContext } from './DuckDBClientContext';
import { DuckDBFileHandle } from './DuckDBFileHandle';
import { FileFlag } from './enums';

/**
 * DuckDB's file system, as seen by one connection. Valid only while that
 * connection is open. `openSync` throws once the connection disconnects or
 * its instance closes. One from an unchecked client context (see
 * `DuckDBClientContext`) is unchecked too.
 */
export class DuckDBFileSystem {
  private readonly file_system: duckdb.FileSystem;
  /** The client context this file system came from. */
  public readonly clientContext: DuckDBClientContext;

  /** Low-level: wraps a node-bindings `FileSystem` from `clientContext`. */
  constructor(
    file_system: duckdb.FileSystem,
    clientContext: DuckDBClientContext,
  ) {
    this.file_system = file_system;
    this.clientContext = clientContext;
  }

  /**
   * Opens the file at `path` with the given flags, which must include READ,
   * WRITE, or both. Throws DuckDB's error if the file cannot be opened.
   */
  public openSync(path: string, flags: readonly FileFlag[]): DuckDBFileHandle {
    const options = duckdb.create_file_open_options();
    for (const flag of flags) {
      duckdb.file_open_options_set_flag(options, flag, true);
    }
    return new DuckDBFileHandle(
      duckdb.file_system_open_sync(this.file_system, path, options),
      this,
    );
  }
}
