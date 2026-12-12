import duckdb from '@duckdb/node-bindings';
import { DuckDBFileHandle } from './DuckDBFileHandle';
import { FileFlag } from './enums';

/**
 * DuckDB's file system, as seen by one connection. Valid only while that
 * connection is open; keeping this object does not keep it open.
 */
export class DuckDBFileSystem {
  private readonly file_system: duckdb.FileSystem;

  constructor(file_system: duckdb.FileSystem) {
    this.file_system = file_system;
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
    );
  }
}
