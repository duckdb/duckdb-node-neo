import { assert, describe, test } from 'vitest';
import { DuckDBGeometryValue, geometryValue } from '../src';
import { withConnection } from './util/testHelpers';

describe('geometryValue from a string', () => {
  const accepted: Record<string, string> = {
    escapes: '\\x00\\x41\\x5C\\xFF',
    'lowercase and mixed case hex digits': '\\xaa\\xAb\\xfF',
    'unescaped quotes': `\\x01"'`,
    'unescaped control characters': '\\x01\u0000\t\n\r\u001f\u007f',
    'text after an escape': '\\x5Cx41 POINT',
  };
  for (const [name, str] of Object.entries(accepted)) {
    test(`decodes ${name} as DuckDB does`, async () => {
      await withConnection(async (connection) => {
        const reader = await connection.runAndReadAll('select $1::BLOB', [str]);
        const blob = reader.getRows()[0][0] as { bytes: Uint8Array };
        assert.deepStrictEqual(
          Array.from(geometryValue(str).bytes),
          Array.from(blob.bytes)
        );
      });
    });
  }

  const rejected: Record<string, string> = {
    'a trailing backslash': 'ab\\',
    'an escape with no digits': '\\x',
    'an escape with one digit': '\\x4',
    'a non-hex first digit': '\\xG1',
    'a non-hex second digit': '\\x4G',
    'an uppercase X': '\\X41',
    'a doubled backslash': '\\\\x41',
    'another escape letter': '\\n41',
    'U+0080': '\u0080',
    'a non-ASCII letter': 'é',
    'a character outside the basic plane': '\u{1F600}',
    'a lone surrogate': '\ud800',
  };
  for (const [name, str] of Object.entries(rejected)) {
    test(`throws on ${name}, which DuckDB rejects`, async () => {
      await withConnection(async (connection) => {
        let error: unknown;
        try {
          await connection.runAndReadAll('select $1::BLOB', [str]);
        } catch (e) {
          error = e;
        }
        assert.match(String(error), /Conversion Error/);
        assert.throws(() => geometryValue(str), /BLOB string/);
      });
    });
  }

  const points: Record<string, string> = {
    'a point': 'POINT(1 2)',
    // 112.0 has a 0x5C byte, which DuckDB writes as \x5C
    'a point with a backslash byte in its WKB': 'POINT(112 2)',
  };
  for (const [name, wkt] of Object.entries(points)) {
    test(`round-trips ${name}`, async () => {
      await withConnection(async (connection) => {
        const reader = await connection.runAndReadAll(
          `select '${wkt}'::GEOMETRY as g, ('${wkt}'::GEOMETRY)::BLOB::VARCHAR as s`
        );
        const [value, str] = reader.getRows()[0] as [
          DuckDBGeometryValue,
          string,
        ];
        assert.strictEqual(value.toString(), str);
        assert.deepStrictEqual(
          Array.from(geometryValue(str).bytes),
          Array.from(value.bytes)
        );
        assert.strictEqual(wkt === 'POINT(112 2)', value.bytes.includes(0x5c));
      });
    });
  }
});
