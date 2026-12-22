import duckdb from '@duckdb/node-bindings';
import { littleEndian } from './dataAccessors';

// This version of DuckDBValidity is almost 10x slower.
// class DuckDBValidity {
//   private readonly validity_pointer: ddb.uint64_pointer;
//   private readonly offset: number;
//   private constructor(validity_pointer: ddb.uint64_pointer, offset: number = 0) {
//     this.validity_pointer = validity_pointer;
//     this.offset = offset;
//   }
//   public static fromVector(vector: ddb.duckdb_vector, itemCount: number, offset: number = 0): DuckDBValidity {
//     const validity_pointer = ddb.duckdb_vector_get_validity(vector);
//     return new DuckDBValidity(validity_pointer, offset);
//   }
//   public itemValid(itemIndex: number): boolean {
//     return ddb.duckdb_validity_row_is_valid(this.validity_pointer, this.offset + itemIndex);
//   }
//   public slice(offset: number): DuckDBValidity {
//     return new DuckDBValidity(this.validity_pointer, this.offset + offset);
//   }
// }

/**
 * A validity bit mask, shared by a vector and its slices so that a NULL set
 * through either is visible to both. `data` is null while every row is valid.
 */
interface ValidityMask {
  data: Uint8Array | null;
  /** Size of the whole mask, rounded up to a multiple of 64 bits. */
  readonly byteLength: number;
}

// DuckDB stores validity in native-endian uint64_t words, low bit first.
// Access one byte at a time to avoid BigInt arithmetic for every row.
function byteIndex(data: Uint8Array, bit: number): number {
  // Keep the errors the BigInt operations raised. Number bitwise operations
  // would truncate a fractional index or treat a missing byte as zero.
  if (!Number.isInteger(bit)) {
    throw new RangeError(`Validity bit index is not an integer: ${bit}`);
  }
  if (bit < 0 || bit >= data.length * 8) {
    throw new TypeError(`Validity bit index out of range: ${bit}`);
  }
  const byte = Math.floor(bit / 8);
  // On big-endian hosts, reverse the eight bytes within each word.
  return littleEndian ? byte : (byte ^ 7) >>> 0;
}

export class DuckDBValidity {
  private readonly mask: ValidityMask;
  private readonly offset: number;
  private constructor(mask: ValidityMask, offset: number) {
    this.mask = mask;
    this.offset = offset;
  }
  public static fromVector(
    vector: duckdb.Vector,
    itemCount: number
  ): DuckDBValidity {
    const byteLength = Math.ceil(itemCount / 64) * 8;
    const data = duckdb.vector_get_validity(vector, byteLength);
    return new DuckDBValidity({ data, byteLength }, 0);
  }
  public itemValid(itemIndex: number): boolean {
    const { data } = this.mask;
    if (!data) {
      return true;
    }
    const bit = this.offset + itemIndex;
    const index = byteIndex(data, bit);
    return (data[index] & (1 << (bit & 7))) !== 0;
  }
  public setItemValid(itemIndex: number, valid: boolean) {
    if (!this.mask.data && !valid) {
      // The first NULL allocates the whole mask, even when set through a slice.
      this.mask.data = new Uint8Array(this.mask.byteLength).fill(0xff);
    }
    const { data } = this.mask;
    if (data) {
      const bit = this.offset + itemIndex;
      const index = byteIndex(data, bit);
      const bitMask = 1 << (bit & 7);
      if (valid) {
        data[index] |= bitMask;
      } else {
        data[index] &= ~bitMask;
      }
    }
  }
  /**
   * Writes the whole mask, not just this slice's rows: rows are bits, so a
   * slice's rows need not start or end on a byte boundary.
   */
  public flush(vector: duckdb.Vector) {
    const { data } = this.mask;
    if (data) {
      duckdb.vector_ensure_validity_writable(vector);
      duckdb.copy_data_to_vector_validity(
        vector,
        0,
        data.buffer as ArrayBuffer,
        data.byteOffset,
        data.byteLength
      );
    }
  }
  public slice(offset: number): DuckDBValidity {
    return new DuckDBValidity(this.mask, this.offset + offset);
  }
}
