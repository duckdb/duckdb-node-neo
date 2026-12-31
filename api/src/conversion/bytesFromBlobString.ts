/**
 * Matches VARCHAR-to-BLOB conversion behavior of DuckDB, the reverse of
 * stringFromBlob: `\xNN` is one byte and any other ASCII character is itself.
 */
export function bytesFromBlobString(str: string): Uint8Array {
  // Never longer than the string, since an escape shrinks four characters to one.
  const bytes = new Uint8Array(str.length);
  let length = 0;
  for (let i = 0; i < str.length; i++) {
    let byte = str.charCodeAt(i);
    if (byte === 0x5c /* backslash */) {
      const escape = str.slice(i, i + 4);
      if (!/^\\x[0-9A-Fa-f]{2}$/.test(escape)) {
        throw new Error(`Invalid hex escape code in BLOB string: ${escape}`);
      }
      byte = parseInt(escape.slice(2), 16);
      i += 3;
    } else if (byte > 0x7f) {
      throw new Error(
        `Non-ASCII character at index ${i} of BLOB string, write its bytes as \\xNN`
      );
    }
    bytes[length++] = byte;
  }
  return bytes.subarray(0, length);
}
