import { assert, describe, expect, test } from 'vitest';
import {
  BIGINT,
  DECIMAL,
  DuckDBDataChunk,
  DuckDBType,
  DuckDBValue,
  HUGEINT,
  INTEGER,
  SMALLINT,
  TINYINT,
  UBIGINT,
  UHUGEINT,
  UINTEGER,
  USMALLINT,
  UTINYINT,
  VARIANT,
  decimalValue,
  variantValue,
} from '../src';
import { withConnection } from './util/testHelpers';

/**
 * Writing a number to a typed array, or a bigint to a DataView, wraps values that
 * don't fit rather than reporting them. Vectors used to do that silently, storing
 * a value other than the one supplied. See duckdb/duckdb-node-neo#469.
 */

interface VectorCase {
  name: string;
  type: DuckDBType;
  min: DuckDBValue;
  max: DuckDBValue;
  aboveMax: DuckDBValue;
  belowMin: DuckDBValue;
  rangeError: string;
}

function numberCase(
  name: string,
  type: DuckDBType,
  min: number,
  max: number
): VectorCase {
  return {
    name,
    type,
    min,
    max,
    aboveMax: max + 1,
    belowMin: min - 1,
    rangeError: `number out of ${name} range`,
  };
}

function bigintCase(
  name: string,
  type: DuckDBType,
  min: bigint,
  max: bigint
): VectorCase {
  return {
    name,
    type,
    min,
    max,
    aboveMax: max + 1n,
    belowMin: min - 1n,
    rangeError: `bigint out of ${name} range`,
  };
}

const numberVectors: VectorCase[] = [
  numberCase('int8', TINYINT, -128, 127),
  numberCase('uint8', UTINYINT, 0, 255),
  numberCase('int16', SMALLINT, -32768, 32767),
  numberCase('uint16', USMALLINT, 0, 65535),
  numberCase('int32', INTEGER, -2147483648, 2147483647),
  numberCase('uint32', UINTEGER, 0, 4294967295),
];

const bigintVectors: VectorCase[] = [
  bigintCase('int64', BIGINT, -(2n ** 63n), 2n ** 63n - 1n),
  bigintCase('uint64', UBIGINT, 0n, 2n ** 64n - 1n),
  bigintCase('int128', HUGEINT, -(2n ** 127n), 2n ** 127n - 1n),
  bigintCase('uint128', UHUGEINT, 0n, 2n ** 128n - 1n),
];

// A chunk owns the memory its vectors are views over, and a vector holds no
// reference back to its chunk, so the chunk has to stay reachable for as long as
// the vector is used. Each test below keeps it in a local.
function chunkFor(type: DuckDBType) {
  return DuckDBDataChunk.create([type], 2);
}

describe('vector setItem range checks', () => {
  for (const vectorCase of [...numberVectors, ...bigintVectors]) {
    describe(vectorCase.name, () => {
      test('min and max round-trip', () => {
        const chunk = chunkFor(vectorCase.type);
        const vector = chunk.getColumnVector(0);
        vector.setItem(0, vectorCase.min);
        vector.setItem(1, vectorCase.max);
        assert.equal(vector.getItem(0), vectorCase.min);
        assert.equal(vector.getItem(1), vectorCase.max);
      });
      test('above max', () => {
        const chunk = chunkFor(vectorCase.type);
        const vector = chunk.getColumnVector(0);
        expect(() => vector.setItem(0, vectorCase.aboveMax)).toThrowError(
          vectorCase.rangeError
        );
      });
      test('below min', () => {
        const chunk = chunkFor(vectorCase.type);
        const vector = chunk.getColumnVector(0);
        expect(() => vector.setItem(0, vectorCase.belowMin)).toThrowError(
          vectorCase.rangeError
        );
      });
    });
  }

  // One width for each storage size, which holds more than the width allows,
  // and the largest width for each.
  for (const width of [3, 4, 8, 9, 17, 18, 37, 38]) {
    test(`DECIMAL(${width}, 1)`, () => {
      const type = DECIMAL(width, 1);
      const max = 10n ** BigInt(width) - 1n;
      const chunk = chunkFor(type);
      const vector = chunk.getColumnVector(0);
      const ends = [
        decimalValue(-max, width, 1),
        decimalValue(max, width, 1),
      ];
      ends.forEach((value, index) => vector.setItem(index, value));
      for (const value of [max + 1n, -max - 1n]) {
        const write = () => vector.setItem(0, decimalValue(value, width, 1));
        expect(write).toThrowError(RangeError);
        expect(write).toThrowError(`value out of DECIMAL(${width}, 1) range`);
      }
      assert.deepEqual([vector.getItem(0), vector.getItem(1)], ends);
    });
  }

  for (const width of [4, 9, 18, 38]) {
    test(`DECIMAL(${width}, 2) with another scale`, () => {
      const chunk = chunkFor(DECIMAL(width, 2));
      const vector = chunk.getColumnVector(0);
      vector.setItem(0, decimalValue(150n, width, 2));
      for (const scale of [0, 1, 3]) {
        const write = () => vector.setItem(0, decimalValue(15n, width, scale));
        expect(write).toThrowError(RangeError);
        expect(write).toThrowError(
          `decimal has scale ${scale}, expected 2 for DECIMAL(${width}, 2)`
        );
      }
      assert.deepEqual(vector.getItem(0), decimalValue(150n, width, 2));
      // Only the scale has to match, not the width.
      vector.setItem(0, decimalValue(15n, 3, 2));
      assert.deepEqual(vector.getItem(0), decimalValue(15n, width, 2));
    });
  }

  test('a DECIMAL in a VARIANT', () => {
    const chunk = chunkFor(VARIANT);
    const vector = chunk.getColumnVector(0);
    const write = (value: bigint) =>
      vector.setItem(0, variantValue(decimalValue(value, 3, 0), DECIMAL(3, 0)));
    expect(() => write(1000n)).toThrowError('value out of DECIMAL(3, 0) range');
    expect(() => write(999n)).not.toThrow();
  });

  // Only the number-backed vectors can be handed a non-integer.
  for (const vectorCase of numberVectors) {
    describe(`${vectorCase.name} non-integers`, () => {
      for (const [name, input] of [
        ['fractional', 1.5],
        ['NaN', NaN],
        ['Infinity', Infinity],
        ['-Infinity', -Infinity],
      ] as const) {
        test(name, () => {
          const chunk = chunkFor(vectorCase.type);
          const vector = chunk.getColumnVector(0);
          expect(() => vector.setItem(0, input)).toThrowError(
            'number is not an integer'
          );
        });
      }
    });
  }

  test('setColumnValues reports an out-of-range value', () => {
    const chunk = DuckDBDataChunk.create([UINTEGER], 2);
    expect(() => chunk.setColumnValues(0, [42, 2 ** 32 + 1])).toThrowError(
      'number out of uint32 range'
    );
  });
});

describe('appender and prepared statement range checks', () => {
  // The report in duckdb/duckdb-node-neo#469.
  test('appendUInteger rejects values that do not fit', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table t (a uinteger, b uinteger)');
      const appender = await connection.createAppender('t');
      expect(() => appender.appendUInteger(2 ** 32 + 1)).toThrowError(
        'number out of uint32 range'
      );
      expect(() => appender.appendUInteger(-1)).toThrowError(
        'number out of uint32 range'
      );
      expect(() => appender.appendUInteger(1.5)).toThrowError(
        'number is not an integer'
      );
      expect(() => appender.appendUInteger(4294967295)).not.toThrow();
    });
  });

  test('bindUInteger rejects values that do not fit', async () => {
    await withConnection(async (connection) => {
      const prepared = await connection.prepare('select ?::uinteger as v');
      expect(() => prepared.bindUInteger(1, 2 ** 32 + 1)).toThrowError(
        'number out of uint32 range'
      );
      expect(() => prepared.bindUInteger(1, 4294967295)).not.toThrow();
    });
  });

  test('bindValue rejects values that do not fit the given type', async () => {
    await withConnection(async (connection) => {
      const prepared = await connection.prepare('select ? as v');
      expect(() => prepared.bindValue(1, 2 ** 32 + 1, UINTEGER)).toThrowError(
        'number out of uint32 range'
      );
    });
  });

  test('a decimal value too big for its width', async () => {
    await withConnection(async (connection) => {
      const tooBig = decimalValue(1000n, 3, 1);
      const rangeError = 'value out of DECIMAL(3, 1) range';
      await connection.run('create table t (v decimal(3, 1))');
      const appender = await connection.createAppender('t');
      expect(() => appender.appendDecimal(tooBig)).toThrowError(rangeError);
      const prepared = await connection.prepare('select ? as v');
      expect(() => prepared.bindDecimal(1, tooBig)).toThrowError(rangeError);
      expect(() => prepared.bind([tooBig])).toThrowError(rangeError);
    });
  });

  // See duckdb/duckdb-node-neo#635.
  describe('HUGEINT', () => {
    const min = -(2n ** 127n);
    const max = 2n ** 127n - 1n;
    const outOfRange = [
      max + 1n,
      min - 1n,
      2n ** 128n - 1n,
      -(2n ** 128n - 1n),
    ];
    const rangeError = 'bigint out of hugeint range';

    test('appendHugeInt', async () => {
      await withConnection(async (connection) => {
        await connection.run('create table t (v hugeint)');
        const appender = await connection.createAppender('t');
        for (const input of outOfRange) {
          expect(() => appender.appendHugeInt(input)).toThrowError(rangeError);
        }
        for (const input of [min, max]) {
          appender.appendHugeInt(input);
          appender.endRow();
        }
        appender.closeSync();
        const reader = await connection.runAndReadAll('from t');
        assert.deepEqual(reader.getRows(), [[min], [max]]);
      });
    });

    test('bindHugeInt and bindValue', async () => {
      await withConnection(async (connection) => {
        const prepared = await connection.prepare('select ? as a, ? as b');
        for (const input of outOfRange) {
          expect(() => prepared.bindHugeInt(1, input)).toThrowError(rangeError);
          expect(() => prepared.bindValue(1, input, HUGEINT)).toThrowError(
            rangeError
          );
        }
        prepared.bindHugeInt(1, min);
        prepared.bindValue(2, max, HUGEINT);
        const reader = await prepared.runAndReadAll();
        assert.deepEqual(reader.getRows(), [[min, max]]);
      });
    });

    test('a bigint with no type given', async () => {
      await withConnection(async (connection) => {
        for (const input of outOfRange) {
          await expect(
            connection.runAndReadAll('select ? as v', [input])
          ).rejects.toThrowError(rangeError);
        }
        const reader = await connection.runAndReadAll(
          'select ? as a, ? as b',
          [min, max]
        );
        assert.deepEqual(reader.getRows(), [[min, max]]);
      });
    });

    test('a decimal value', () => {
      for (const input of outOfRange) {
        expect(() => decimalValue(input, 38, 0).toDouble()).toThrowError(
          rangeError
        );
      }
    });
  });
});
