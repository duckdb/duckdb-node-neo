import { bytesFromString } from '../conversion/bytesFromString';
import { stringFromBlob } from '../conversion/stringFromBlob';

export class DuckDBBlobValue {
  public readonly bytes: Uint8Array;

  public constructor(bytes: Uint8Array) {
    this.bytes = bytes;
  }

  /** Matches BLOB-to-VARCHAR conversion behavior of DuckDB. */
  public toString(): string {
    return stringFromBlob(this.bytes);
  }

  /** Encodes the string as UTF-8; `\xNN` escapes are not decoded. */
  public static fromString(str: string): DuckDBBlobValue {
    return new DuckDBBlobValue(Buffer.from(bytesFromString(str)));
  }
}

/** Takes raw bytes, or a string to encode as UTF-8 (`\xNN` is not decoded). */
export function blobValue(input: Uint8Array | string): DuckDBBlobValue {
  if (typeof input === 'string') {
    return DuckDBBlobValue.fromString(input);
  }
  return new DuckDBBlobValue(input);
}
