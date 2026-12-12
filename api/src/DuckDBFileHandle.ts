import duckdb from '@duckdb/node-bindings';

/**
 * An open file. Close it before its instance closes: the handle does not keep
 * the instance alive, so using, closing, or collecting it afterwards can crash
 * the process. It stays usable after the connection it was opened through is
 * disconnected. Operations throw once it is closed.
 */
export class DuckDBFileHandle {
  private readonly file_handle: duckdb.FileHandle;

  constructor(file_handle: duckdb.FileHandle) {
    this.file_handle = file_handle;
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
