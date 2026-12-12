import duckdb from '@duckdb/node-bindings';
import type { DuckDBClientContext } from './DuckDBClientContext';
import { DuckDBFileHandle } from './DuckDBFileHandle';
import { FileFlag } from './enums';

/**
 * DuckDB's file system, as seen by one connection. Valid only while that
 * connection is open. `openSync` throws once the connection disconnects or
 * its instance closes, except for a file system from a function callback's
 * client context, which is unchecked: use that only during the callback.
 */
export class DuckDBFileSystem {
  private readonly file_system: duckdb.FileSystem;
  private readonly clientContext: DuckDBClientContext;

  /** @internal */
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
    this.clientContext.assertCanOpenFiles();
    const options = duckdb.create_file_open_options();
    for (const flag of flags) {
      duckdb.file_open_options_set_flag(options, flag, true);
    }
    const fileHandle = new DuckDBFileHandle(
      duckdb.file_system_open_sync(this.file_system, path, options),
      this,
    );
    this.clientContext.trackFileHandle(fileHandle);
    return fileHandle;
  }
}
