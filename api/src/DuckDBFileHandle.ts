import duckdb from '@duckdb/node-bindings';
import type { DuckDBFileSystem } from './DuckDBFileSystem';

/**
 * An open file. It stays usable after the connection it was opened through
 * is disconnected. Closing the instance closes it, after which operations
 * throw. A handle opened through an unchecked client context (see
 * `DuckDBClientContext`) is not closed that way: close it before its
 * instance closes, or using or collecting it afterwards can crash the
 * process.
 */
export class DuckDBFileHandle {
  private readonly file_handle: duckdb.FileHandle;
  /** The file system this handle was opened through. */
  public readonly fileSystem: DuckDBFileSystem;

  /**
   * Low-level: wraps a node-bindings `FileHandle` opened through
   * `fileSystem`.
   */
  constructor(file_handle: duckdb.FileHandle, fileSystem: DuckDBFileSystem) {
    this.file_handle = file_handle;
    this.fileSystem = fileSystem;
  }

  /**
   * Reads up to `buffer.byteLength` bytes into `buffer`, from the current
   * position. Returns the number of bytes read, which can be fewer than
   * asked for: 0 at the end of the file.
   */
  public readSync(buffer: Uint8Array): number {
    return duckdb.file_handle_read_sync(this.file_handle, buffer);
  }

  /**
   * Writes `data` at the current position. Returns the number of bytes
   * written.
   */
  public writeSync(data: Uint8Array): number {
    return duckdb.file_handle_write_sync(this.file_handle, data);
  }

  public get position(): number {
    return this.getPosition();
  }
  public getPosition(): number {
    return duckdb.file_handle_tell(this.file_handle);
  }

  public get size(): number {
    return this.getSize();
  }
  public getSize(): number {
    return duckdb.file_handle_size(this.file_handle);
  }

  public seek(position: number) {
    duckdb.file_handle_seek(this.file_handle, position);
  }

  /** Flushes written data to storage. */
  public syncSync() {
    duckdb.file_handle_sync_sync(this.file_handle);
  }

  /** Closing again does nothing. */
  public closeSync() {
    duckdb.file_handle_close_sync(this.file_handle);
  }

  /** Same as closeSync; lets `using` close the handle. */
  public [Symbol.dispose]() {
    this.closeSync();
  }
}
