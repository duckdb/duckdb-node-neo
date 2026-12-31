import { assert, beforeAll, describe, test } from 'vitest';
import {
  BLOB,
  DuckDBConnection,
  DuckDBListValue,
  DuckDBType,
  DuckDBValue,
  LIST,
  MAP,
  STRUCT,
  TUPLE,
  VARCHAR,
  blobValue,
  geometryValue,
  listValue,
  mapValue,
  structValue,
  tupleValue,
  unionValue,
  variantValue,
} from '../src';
import { setDefaultTimezone, withConnection } from './util/testHelpers';

/** Reads the single value of a query. */
async function readOne(
  connection: DuckDBConnection,
  sql: string,
  params?: DuckDBValue[],
): Promise<DuckDBValue> {
  const reader = await connection.runAndReadAll(sql, params);
  return reader.getRows()[0][0];
}

/** Asserts that DuckDB reads the text of the value as the same value. */
async function assertReadsBack(
  connection: DuckDBConnection,
  value: DuckDBValue,
  type: DuckDBType | string,
) {
  const text = String(value);
  assert.deepStrictEqual(
    await readOne(connection, `select $1::VARCHAR::${type}`, [text]),
    value,
    `${text} cast to ${type}`,
  );
}

/** Every character from U+0001 to U+00FF, alone and inside other text. */
const CHARACTER_STRINGS = Array.from({ length: 255 }, (_, i) =>
  String.fromCharCode(i + 1),
).flatMap((c) => [c, `a${c}b`, `${c}${c}`]);

describe('toString of nested values', () => {
  beforeAll(setDefaultTimezone);

  test.each([
    // strings
    [`['a', 'b']`, 'VARCHAR[]', `['a', 'b']`],
    [`['it''s']`, 'VARCHAR[]', `['it\\'s']`],
    [`['a\\b']`, 'VARCHAR[]', `['a\\\\b']`],
    [`['a\\''b']`, 'VARCHAR[]', `['a\\\\\\'b']`],
    [`['', ' ', 'NULL', NULL]`, 'VARCHAR[]', `['', ' ', 'NULL', NULL]`],
    [`['a, b', '[c]', '"d"']`, 'VARCHAR[]', `['a, b', '[c]', '"d"']`],
    [`['x'::ENUM('x', 'y')]`, `ENUM('x', 'y')[]`, `['x']`],
    // not quoted
    [`[1, NULL]`, 'INTEGER[]', '[1, NULL]'],
    [`[true, false]`, 'BOOLEAN[]', '[true, false]'],
    [`[12345678901234567890]`, 'HUGEINT[]', '[12345678901234567890]'],
    [`[1.50]`, 'DECIMAL(3,2)[]', '[1.50]'],
    [`['123'::BIGNUM]`, 'BIGNUM[]', '[123]'],
    [
      `['-0'::DOUBLE, 0, 1.5, 1e300, 'inf', '-inf', 'nan']`,
      'DOUBLE[]',
      '[-0, 0, 1.5, 1e+300, Infinity, -Infinity, NaN]',
    ],
    // other quoted types
    [`['a, b'::BLOB]`, 'BLOB[]', `['a, b']`],
    [`['\\x00'::BLOB]`, 'BLOB[]', `['\\\\x00']`],
    [`['\\x5C\\x27'::BLOB]`, 'BLOB[]', `['\\\\x5C\\\\x27']`],
    [`[DATE '2020-01-02']`, 'DATE[]', `['2020-01-02']`],
    [`[TIME '01:02:03']`, 'TIME[]', `['01:02:03']`],
    [
      `[TIMESTAMP '2020-01-02 03:04:05']`,
      'TIMESTAMP[]',
      `['2020-01-02 03:04:05']`,
    ],
    [
      `[TIMESTAMPTZ '2020-01-02 03:04:05+00']`,
      'TIMESTAMPTZ[]',
      `['2020-01-01 21:34:05-05:30']`,
    ],
    [`[INTERVAL '1 day']`, 'INTERVAL[]', `['1 day']`],
    [`['101'::BIT]`, 'BIT[]', `['101']`],
    [
      `['00112233-4455-6677-8899-aabbccddeeff'::UUID]`,
      'UUID[]',
      `['00112233-4455-6677-8899-aabbccddeeff']`,
    ],
    // containers
    [`{'it''s': 1}`, `STRUCT("it's" INTEGER)`, `{'it\\'s': 1}`],
    [`map(['k'], [1])`, 'MAP(VARCHAR, INTEGER)', `{'k'=1}`],
    [`map(['a=b'], ['c=d'])`, 'MAP(VARCHAR, VARCHAR)', `{'a=b'='c=d'}`],
    [`row(1, 'a')`, 'TUPLE(INTEGER, VARCHAR)', `(1, 'a')`],
    [`array_value('it''s')`, 'VARCHAR[1]', `['it\\'s']`],
    [`[array_value(1, 2)]`, 'INTEGER[2][]', '[[1, 2]]'],
    [
      `[{'m': map([[1]], [DATE '2020-01-02'])}]`,
      'STRUCT(m MAP(INTEGER[], DATE))[]',
      `[{'m': {[1]='2020-01-02'}}]`,
    ],
    // a UNION is written as the value it holds
    [`[union_value(u := 'a, b')]`, 'UNION(u VARCHAR)[]', `['a, b']`],
  ])('%s', async (sql, type, expected) => {
    await withConnection(async (connection) => {
      const value = await readOne(connection, `select (${sql})::${type}`);
      assert.strictEqual(String(value), expected);
      await assertReadsBack(connection, value, type);
    });
  });

  test('every character in a string, key, and BLOB', async () => {
    await withConnection(async (connection) => {
      const strings = CHARACTER_STRINGS;
      await assertReadsBack(connection, listValue(strings), LIST(VARCHAR));
      await assertReadsBack(
        connection,
        tupleValue(strings),
        TUPLE(strings.map(() => VARCHAR)),
      );
      await assertReadsBack(
        connection,
        mapValue(strings.map((s) => ({ key: s, value: s }))),
        MAP(VARCHAR, VARCHAR),
      );
      // The prefix keeps names that differ only in case distinct.
      const names = strings.map((s, i) => `${i}${s}`);
      await assertReadsBack(
        connection,
        structValue(Object.fromEntries(names.map((name) => [name, name]))),
        STRUCT(Object.fromEntries(names.map((name) => [name, VARCHAR]))),
      );
      const blobs = Array.from({ length: 256 }, (_, i) =>
        blobValue(Buffer.from([i, 0x61, i, i])),
      );
      await assertReadsBack(connection, listValue(blobs), LIST(BLOB));
    });
  });

  test('every type in every container', async () => {
    await withConnection(async (connection) => {
      // UNION and GEOMETRY can't always be cast from text; see the tests below.
      const columns = await connection.runAndReadAll(
        `select * exclude ("union", geometry) from test_all_types() limit 0`,
      );
      for (const name of columns.columnNames()) {
        // The minimum TIMESTAMPTZ is out of range when it is cast back with a
        // negative offset, as set above. With a positive one, the maximum is.
        const where =
          name === 'timestamp_tz'
            ? `where timestamp_tz is distinct from
                (select min(timestamp_tz) from test_all_types())`
            : '';
        const result = await connection.runAndReadAll(`
          select [v] as l, array_value(v) as a, {'k': v} as s,
            map([1], [v]) as m, row(v, 1) as t
          from (select "${name}" as v from test_all_types() ${where})
        `);
        const types = result.columnTypes();
        for (const row of result.getRows()) {
          for (let i = 0; i < row.length; i++) {
            await assertReadsBack(connection, row[i], types[i]);
          }
        }
      }
    });
  });

  test('UNION and VARIANT', () => {
    assert.strictEqual(variantValue(null).toString(), 'NULL');
    assert.strictEqual(variantValue(`it's`).toString(), `it's`);
    assert.strictEqual(
      variantValue(listValue([`it's`])).toString(),
      `['it\\'s']`,
    );
    for (const wrap of [
      (value: DuckDBValue) => variantValue(value),
      (value: DuckDBValue) => unionValue('u', value),
      (value: DuckDBValue) => unionValue('u', variantValue(value)),
    ]) {
      assert.strictEqual(
        listValue([
          wrap(null),
          wrap(1),
          wrap(`it's`),
          wrap(blobValue('a, b')),
          wrap(listValue(['a'])),
        ]).toString(),
        `[NULL, 1, 'it\\'s', 'a, b', ['a']]`,
      );
    }
  });

  test('a string in a VARIANT list is read back as a string', async () => {
    await withConnection(async (connection) => {
      const value = await readOne(
        connection,
        `select ['it''s'::VARIANT, 'a\\b'::VARIANT]`,
      );
      await assertReadsBack(connection, value, 'VARIANT[]');
    });
  });

  test('a JSON list is read back through VARCHAR[]', async () => {
    await withConnection(async (connection) => {
      const value = await readOne(
        connection,
        `select ['{"a": "it''s \\n"}'::JSON, '[1, "b"]'::JSON]`,
      );
      await assertReadsBack(connection, value, 'VARCHAR[]::JSON[]');
    });
  });

  test('a GEOMETRY list is read back through BLOB[] or geometryValue', async () => {
    await withConnection(async (connection) => {
      const points = [
        '0101000000000000000000F03F0000000000000040', // POINT (1 2)
        '010100000000000000005C5C400000000000000000', // contains byte 0x5C
        '010100000000000000002727400000000000000000', // contains byte 0x27
      ].map((hex) => geometryValue(Buffer.from(hex, 'hex')));
      await assertReadsBack(
        connection,
        listValue(points),
        'BLOB[]::GEOMETRY[]',
      );
      const texts = await readOne(connection, 'select $1::VARCHAR::VARCHAR[]', [
        listValue(points).toString(),
      ]);
      assert.instanceOf(texts, DuckDBListValue);
      assert.deepStrictEqual(
        texts.items.map((text) => geometryValue(text as string)),
        points,
      );
    });
  });
});
