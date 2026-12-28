import duckdb from '@duckdb/node-bindings';
import { expect, test } from 'vitest';
import {
  BIGNUM,
  BIT,
  BLOB,
  BOOLEAN,
  DuckDBBlobVector,
  DuckDBDataChunk,
  DuckDBDecimal16Vector,
  DuckDBConnection,
  DuckDBGeometryValue,
  DuckDBHugeIntVector,
  DuckDBListVector,
  DuckDBStructVector,
  DuckDBTupleVector,
  DuckDBType,
  DuckDBValue,
  DuckDBVector,
  ARRAY,
  BIGINT,
  FLOAT,
  GEOMETRY,
  INTEGER,
  LIST,
  MAP,
  STRUCT,
  UNION,
  VARCHAR,
  VARIANT,
  arrayValue,
  bitValue,
  blobValue,
  listValue,
  mapValue,
  structValue,
  unionValue,
  variantValue,
} from '../src';
import { getBigNumFromBytes } from '../src/vectors/dataAccessors';
import { withConnection } from './util/testHelpers';

async function geometry(
  connection: DuckDBConnection,
  wkt: string
): Promise<DuckDBGeometryValue> {
  const reader = await connection.runAndReadAll(
    `select '${wkt}'::GEOMETRY as g`
  );
  return reader.getRows()[0][0] as DuckDBGeometryValue;
}

// Each type gets a short value (stored inline, twelve bytes or fewer) and a
// long one (stored behind a pointer).
async function cases(
  connection: DuckDBConnection
): Promise<[DuckDBType, DuckDBValue, DuckDBValue][]> {
  return [
    [VARCHAR, 'short', 'a string longer than twelve bytes'],
    [BLOB, blobValue('short'), blobValue('a blob longer than twelve bytes')],
    [BIT, bitValue('0101'), bitValue('01'.repeat(100))],
    [BIGNUM, 12345n, -(10n ** 100n)],
    [
      GEOMETRY,
      await geometry(connection, 'POINT(1 2)'),
      await geometry(connection, 'LINESTRING(0 0, 1 1, 2 2)'),
    ],
  ];
}

test('a vector reads back its own writes, before and after flush', async () => {
  await withConnection(async (connection) => {
    for (const [type, short, long] of await cases(connection)) {
      const chunk = DuckDBDataChunk.create([type], 3);
      const vector = chunk.getColumnVector(0);
      vector.setItem(0, short);
      vector.setItem(1, long);
      vector.setItem(2, short);
      vector.setItem(2, null);
      for (const when of ['before flush', 'after flush']) {
        expect(
          [vector.getItem(0), vector.getItem(1), vector.getItem(2)],
          `${type} ${when}`
        ).toEqual([short, long, null]);
        vector.flush();
      }
    }
  });
});

test('the written values are what DuckDB stores', async () => {
  await withConnection(async (connection) => {
    for (const [type, short, long] of await cases(connection)) {
      await connection.run(`create or replace table t (v ${type})`);
      const chunk = DuckDBDataChunk.create([type]);
      chunk.setRows([[short], [long], [null]]);
      const appender = await connection.createAppender('t');
      appender.appendDataChunk(chunk);
      appender.closeSync();
      const reader = await connection.runAndReadAll(`select v from t`);
      // Compared as strings: DuckDB returns a Buffer where the input may hold
      // a plain Uint8Array.
      expect(
        reader.getRows().map(([v]) => (v === null ? null : String(v))),
        String(type)
      ).toEqual([String(short), String(long), null]);
    }
  });
});

test('a BLOB vector returns written bytes from getItemBytes', () => {
  const chunk = DuckDBDataChunk.create([BLOB], 2);
  const vector = chunk.getColumnVector(0) as DuckDBBlobVector;
  vector.setItem(0, blobValue('abc'));
  vector.setItem(1, null);
  expect(Array.from(vector.getItemBytes(0)!)).toEqual([97, 98, 99]);
  expect(vector.getItemBytes(1)).toBeNull();
});

test('too few bytes for a BIGNUM is a clear error', () => {
  expect(() => getBigNumFromBytes(new Uint8Array(0))).toThrowError(
    'Malformed BIGNUM: 0 bytes, expected at least 4'
  );
});

/**
 * Creates the enum types that `fixedWidthTypes` uses, one for each index size.
 * DuckDB parses an enum's values much faster here than in a cast or a column
 * type, which matters for the 70,000 values that a 32-bit index needs.
 */
async function createEnumTypes(connection: DuckDBConnection) {
  for (const [name, count] of [
    ['ENUM8', 5],
    ['ENUM16', 300],
    ['ENUM32', 70000],
  ] as const) {
    const values = Array.from({ length: count }, (_, i) => `'e${i + 1}'`);
    await connection.run(`create type ${name} as enum (${values.join(', ')})`);
  }
}

// Writing through a slice. One SQL type and expression per fixed-width vector
// class, giving a distinct value for each `i` in 1..5. Needs `createEnumTypes`.
const fixedWidthTypes: [string, string][] = [
  ['BOOLEAN', 'i % 2 = 0'],
  ['TINYINT', 'i::TINYINT'],
  ['SMALLINT', 'i::SMALLINT'],
  ['INTEGER', 'i::INTEGER'],
  ['BIGINT', 'i::BIGINT'],
  ['HUGEINT', 'i::HUGEINT'],
  ['UTINYINT', 'i::UTINYINT'],
  ['USMALLINT', 'i::USMALLINT'],
  ['UINTEGER', 'i::UINTEGER'],
  ['UBIGINT', 'i::UBIGINT'],
  ['UHUGEINT', 'i::UHUGEINT'],
  ['FLOAT', '(i / 2)::FLOAT'],
  ['DOUBLE', '(i / 2)::DOUBLE'],
  ['DECIMAL(4,1)', '(i / 2)::DECIMAL(4,1)'],
  ['DECIMAL(9,2)', '(i / 2)::DECIMAL(9,2)'],
  ['DECIMAL(18,3)', '(i / 2)::DECIMAL(18,3)'],
  ['DECIMAL(38,4)', '(i / 2)::DECIMAL(38,4)'],
  ['DATE', "DATE '2024-01-01' + i::INTEGER"],
  ['TIME', "TIME '00:00:00' + to_seconds(i)"],
  ['TIME_NS', "(TIME '00:00:00' + to_seconds(i))::TIME_NS"],
  ['TIMETZ', "('12:00:0' || i || '+01')::TIMETZ"],
  ['TIMESTAMP', "TIMESTAMP '2024-01-01' + to_days(i::INTEGER)"],
  ['TIMESTAMP_S', "(TIMESTAMP '2024-01-01' + to_days(i::INTEGER))::TIMESTAMP_S"],
  ['TIMESTAMP_MS', "(TIMESTAMP '2024-01-01' + to_days(i::INTEGER))::TIMESTAMP_MS"],
  ['TIMESTAMP_NS', "(TIMESTAMP '2024-01-01' + to_days(i::INTEGER))::TIMESTAMP_NS"],
  ['TIMESTAMPTZ', "('2024-01-0' || i || ' 00:00:00+00')::TIMESTAMPTZ"],
  ['TIMESTAMPTZ_NS', "('2024-01-0' || i || ' 00:00:00+00')::TIMESTAMPTZ_NS"],
  ['INTERVAL', 'to_days(i::INTEGER)'],
  ['UUID', "('00000000-0000-0000-0000-00000000000' || i)::UUID"],
  ['ENUM8', "('e' || i)::ENUM8"],
  ['ENUM16', "('e' || i)::ENUM16"],
  ['ENUM32', "('e' || i)::ENUM32"],
];

test('a write through a slice lands in the slice\'s rows', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    for (const [name, expression] of fixedWidthTypes) {
      const source = await connection.runAndReadAll(
        `select ${expression} as v from range(1, 6) t(i)`
      );
      const type = source.columnType(0);
      const [a, b, c, d, e] = source.getRows().map(([v]) => v);
      const chunk = DuckDBDataChunk.create([type]);
      chunk.setRows([[a], [b], [c], [d]]);
      const parent = chunk.getColumnVector(0);
      const slice = parent.slice(2, 2);
      slice.setItem(0, e); // row 2
      parent.setItem(3, a); // row 3, which the slice also covers
      expect(parent.getItem(2), name).toEqual(e);
      expect(slice.getItem(1), name).toEqual(a);
      slice.flush();
      // A later flush of the parent must not undo the slice's write.
      parent.flush();

      await storeChunk(connection, name, chunk);
      const stored = await queryRows(connection, `select v from t`);
      expect(stored.map(([v]) => String(v)), name).toEqual(
        [a, b, e, a].map(String)
      );
    }
  });
});

test('a NULL written through a slice is stored in the slice\'s row', async () => {
  await withConnection(async (connection) => {
    // No NULLs yet, so the vector has no validity mask until the slice
    // writes one, and row 100 is past the first 64 rows.
    const chunk = DuckDBDataChunk.create([INTEGER]);
    chunk.setRows(Array.from({ length: 130 }, (_, i) => [i]));
    const parent = chunk.getColumnVector(0);
    const slice = parent.slice(100, 10);
    slice.setItem(0, null);
    expect(parent.getItem(100)).toBeNull();
    expect(parent.getItem(101)).toBe(101);
    slice.flush();

    await connection.run(`create table t (v INTEGER)`);
    const appender = await connection.createAppender('t');
    appender.appendDataChunk(chunk);
    appender.closeSync();
    const reader = await connection.runAndReadAll(
      `select rowid from t where v is null`
    );
    expect(reader.getRowsJS()).toEqual([[100n]]);
  });
});

test('a slice reads and updates validity across byte and word boundaries', async () => {
  await withConnection(async (connection) => {
    const result = await connection.run(
      `select case when i in (7, 63, 65) then null else i::integer end
       from range(67) t(i)`
    );
    const chunk = result.getChunk(0);
    const parent = chunk.getColumnVector(0);
    expect(parent.slice(6, 4).toArray()).toEqual([6, null, 8, 9]);
    const slice = parent.slice(62, 5);
    expect(slice.toArray()).toEqual([62, null, 64, null, 66]);

    slice.setItem(1, 63);
    parent.setItem(64, null);
    expect(parent.getItem(63)).toBe(63);
    expect(slice.toArray()).toEqual([62, 63, null, null, 66]);
    slice.flush();

    await connection.run(`create table t (v INTEGER)`);
    const appender = await connection.createAppender('t');
    appender.appendDataChunk(chunk);
    appender.closeSync();
    const stored = await connection.runAndReadAll(
      `select rowid from t where v is null order by rowid`
    );
    expect(stored.getRowsJS()).toEqual([[7n], [64n], [65n]]);
  });
});

test('invalid bit indices leave the validity mask unchanged', () => {
  const chunk = DuckDBDataChunk.create([INTEGER]);
  chunk.setColumns([[10, 20, null]]);
  const vector = chunk.getColumnVector(0);
  for (const index of [-1, 64]) {
    expect(() => vector.getItem(index)).toThrow(RangeError);
    expect(() => vector.setItem(index, null)).toThrow(RangeError);
  }
  expect(() => vector.getItem(1.5)).toThrow(RangeError);
  expect(() => vector.setItem(1.5, null)).toThrow(RangeError);
  expect(() => vector.setItem(2.5, 99)).toThrow(RangeError);
  expect(vector.toArray()).toEqual([10, 20, null]);
});

test('writes through slices of STRUCT and ARRAY columns land in place', async () => {
  await withConnection(async (connection) => {
    const types = [STRUCT({ a: INTEGER, b: VARCHAR }), ARRAY(INTEGER, 2)];
    const chunk = DuckDBDataChunk.create(types);
    chunk.setRows(
      [1, 2, 3].map((i) => [
        structValue({ a: i, b: `s${i}` }),
        arrayValue([i, i * 10]),
      ])
    );
    const struct = chunk.getColumnVector(0).slice(1, 2);
    struct.setItem(1, structValue({ a: 99, b: 'new' }));
    struct.flush();
    const array = chunk.getColumnVector(1).slice(1, 2);
    array.setItem(1, arrayValue([7, 8]));
    array.flush();

    await connection.run(
      `create table t (s STRUCT(a INTEGER, b VARCHAR), a INTEGER[2])`
    );
    const appender = await connection.createAppender('t');
    appender.appendDataChunk(chunk);
    appender.closeSync();
    const reader = await connection.runAndReadAll(
      `select s.a, s.b, a from t`
    );
    expect(reader.getRowsJS()).toEqual([
      [1, 's1', [1, 10]],
      [2, 's2', [2, 20]],
      [99, 'new', [7, 8]],
    ]);
  });
});

/**
 * Writes through a slice of a slice and through the parent, on wrappers
 * re-created after the rows were written, so no row starts out cached.
 * Rows are [a, a, a, a]; ends as [a, b, b, b].
 */
async function assertSliceWrites(
  connection: DuckDBConnection,
  type: DuckDBType,
  a: DuckDBValue,
  b: DuckDBValue
) {
  const chunk = DuckDBDataChunk.create([type]);
  chunk.setRows([[a], [a], [a], [a]]);
  chunk.rowCount = 4; // drop the wrappers setRows used
  const parent = chunk.getColumnVector(0);
  const outer = parent.slice(1, 3); // rows 1..3
  const inner = outer.slice(1, 2); // rows 2..3
  inner.setItem(0, b); // row 2
  parent.setItem(3, b); // row 3
  outer.setItem(0, b); // row 1
  const name = String(type);
  expect(parent.getItem(2), name).toEqual(b);
  expect(inner.getItem(1), name).toEqual(b);
  expect(parent.getItem(1), name).toEqual(b);
  expect(outer.getItem(1), name).toEqual(b);
  inner.flush();
  // Still visible after a flush, which for LIST rebuilds the child vector.
  expect(inner.getItem(0), name).toEqual(b);
  expect(outer.getItem(2), name).toEqual(b);
  parent.flush();

  await connection.run(`create or replace table t (v ${type})`);
  const appender = await connection.createAppender('t');
  appender.appendDataChunk(chunk);
  appender.closeSync();
  const stored = await connection.runAndReadAll(`select v from t`);
  expect(
    stored.getRows().map(([v]) => String(v)),
    name
  ).toEqual([a, b, b, b].map(String));
}

// JS reads return null for a UNION whose tag is NULL, even if DuckDB counts the
// row as non-NULL, so these tests also check NULLs in SQL.
const unionType = UNION({ n: INTEGER, s: VARCHAR });
const unionN = unionValue('n', 1);
const unionS = unionValue('s', 'a string longer than twelve bytes');

async function storeChunk(
  connection: DuckDBConnection,
  type: DuckDBType | string,
  chunk: DuckDBDataChunk
) {
  await connection.run(`create or replace table t (v ${type})`);
  const appender = await connection.createAppender('t');
  appender.appendDataChunk(chunk);
  appender.closeSync();
}

async function queryRows(connection: DuckDBConnection, sql: string) {
  return (await connection.runAndReadAll(sql)).getRows();
}

test('a NULL UNION is stored as NULL', async () => {
  await withConnection(async (connection) => {
    // A NULL member does not make the UNION itself NULL.
    const rows = [[unionN], [null], [unionValue('s', null)]];
    const chunk = DuckDBDataChunk.create([unionType]);
    chunk.setRows(rows);
    await storeChunk(connection, unionType, chunk);
    expect(await queryRows(connection, `select v from t`)).toEqual(rows);
    expect(await queryRows(connection, `select v is null from t`)).toEqual([
      [false],
      [true],
      [false],
    ]);
    expect(await queryRows(connection, `select count(v) from t`)).toEqual([
      [2n],
    ]);
  });
});

test('a NULL written over a UNION clears its tag and members', async () => {
  await withConnection(async (connection) => {
    const chunk = DuckDBDataChunk.create([unionType]);
    chunk.setRows([[unionN], [unionS]]);
    const vector = chunk.getColumnVector(0);
    vector.setItem(0, null);
    vector.setItem(1, null);
    vector.flush();
    await storeChunk(connection, unionType, chunk);
    expect(
      await queryRows(
        connection,
        `select v is null, union_tag(v), v.n, v.s from t`
      )
    ).toEqual([
      [true, null, null, null],
      [true, null, null, null],
    ]);
  });
});

test('an unknown UNION tag is an error and leaves the row unchanged', async () => {
  await withConnection(async (connection) => {
    const chunk = DuckDBDataChunk.create([unionType]);
    chunk.setRows([[unionN], [null]]);
    const vector = chunk.getColumnVector(0);
    for (const row of [0, 1]) {
      expect(() => vector.setItem(row, unionValue('nope', 5))).toThrowError(
        'Tag "nope" is not a member of UNION("n" INTEGER, "s" VARCHAR)'
      );
    }
    vector.flush();
    await storeChunk(connection, unionType, chunk);
    expect(await queryRows(connection, `select v, v is null from t`)).toEqual([
      [unionN, false],
      [null, true],
    ]);
  });
});

test('a UNION can have a member named "tag"', async () => {
  await withConnection(async (connection) => {
    const type = UNION({ n: INTEGER, tag: VARCHAR });
    const rows = [[unionValue('tag', 'a')], [unionN], [null]];
    const chunk = DuckDBDataChunk.create([type]);
    chunk.setRows(rows);
    await storeChunk(connection, type, chunk);
    expect(await queryRows(connection, `select v from t`)).toEqual(rows);
    expect(
      await queryRows(connection, `select union_tag(v), v is null from t`)
    ).toEqual([
      ['tag', false],
      ['n', false],
      [null, true],
    ]);
  });
});

test('a UNION written over a NULL row replaces it', async () => {
  await withConnection(async (connection) => {
    const cases: [DuckDBType, string, DuckDBValue][] = [
      [unionType, `null::${unionType}`, unionS],
      [
        STRUCT({ u: unionType }),
        `{'u': null::${unionType}}`,
        structValue({ u: unionS }),
      ],
    ];
    for (const [type, sql, value] of cases) {
      const result = await connection.run(`select ${sql} as v from range(2)`);
      const chunk = result.getChunk(0);
      const vector = chunk.getColumnVector(0);
      const untouched = vector.getItem(1);
      vector.setItem(0, value);
      for (const when of ['before flush', 'after flush']) {
        expect(vector.toArray(), `${type} ${when}`).toEqual([value, untouched]);
        vector.flush();
      }
      await storeChunk(connection, type, chunk);
      expect(await queryRows(connection, `select v from t`)).toEqual([
        [value],
        [untouched],
      ]);
    }
  });
});

test('a UNION vector and its slices see each other\'s NULLs', async () => {
  await withConnection(async (connection) => {
    // For each type, a value holding a NULL UNION, one holding none, and the
    // SQL for whether the UNION in `v` is NULL.
    const cases: [DuckDBType, DuckDBValue, DuckDBValue, string][] = [
      [unionType, null, unionN, 'v is null'],
      [
        STRUCT({ u: unionType }),
        structValue({ u: null }),
        structValue({ u: unionN }),
        'v.u is null',
      ],
      [
        LIST(unionType),
        listValue([unionN, null]),
        listValue([unionN, unionS]),
        'v[2] is null',
      ],
    ];
    for (const [type, withNull, withoutNull, isNull] of cases) {
      const nulls = () => queryRows(connection, `select ${isNull} from t`);
      await assertSliceWrites(connection, type, withNull, withoutNull);
      expect(await nulls(), String(type)).toEqual([
        [true],
        [false],
        [false],
        [false],
      ]);
      await assertSliceWrites(connection, type, withoutNull, withNull);
      expect(await nulls(), String(type)).toEqual([
        [false],
        [true],
        [true],
        [true],
      ]);
    }
  });
});

// Writes row 2 of a six-row query result and flushes, through the parent or one
// of its slices, then reads every row through all of them and from DuckDB. The
// rows are not read before the flush.
async function assertFlushKeepsOtherRows(
  connection: DuckDBConnection,
  sql: string,
  written: DuckDBValue
) {
  const expected = (await queryRows(connection, sql)).map(([v]) => v);
  expect(expected.length).toBe(6);
  expected[2] = written;

  for (const writer of ['parent', 'slice', 'sibling', 'sliceOfSlice']) {
    const chunk = (await connection.run(sql)).getChunk(0);
    const parent = chunk.getColumnVector(0);
    const type = parent.type;
    const slice = parent.slice(1, 4); // rows 1..4
    const views = {
      parent: { vector: parent, firstRow: 0 },
      slice: { vector: slice, firstRow: 1 },
      sibling: { vector: parent.slice(2, 4), firstRow: 2 }, // rows 2..5
      sliceOfSlice: { vector: slice.slice(1, 3), firstRow: 2 }, // rows 2..4
    };
    const { vector, firstRow } = views[writer as keyof typeof views];
    vector.setItem(2 - firstRow, written);
    vector.flush();
    for (const [reader, view] of Object.entries(views)) {
      expect(
        view.vector.toArray(),
        `${type} written through ${writer}, read through ${reader}`
      ).toEqual(
        expected.slice(view.firstRow, view.firstRow + view.vector.itemCount)
      );
    }

    await storeChunk(connection, type, chunk);
    expect(
      (await queryRows(connection, 'select v from t')).map(([v]) => v),
      `${type} written through ${writer}, stored`
    ).toEqual(expected);
  }
}

// Fewer and more nodes than each of the rows below, so that a flush moves the
// offsets of the later rows down or up.
const shortVariant = variantValue(9, INTEGER);
const longVariant = variantValue(
  structValue({
    p: listValue([1n, 2n, 3n, 4n, 5n]),
    q: 6,
    r: 7,
    s: 8,
    t: 9,
  }),
  STRUCT({ p: LIST(BIGINT), q: INTEGER, r: INTEGER, s: INTEGER, t: INTEGER })
);

const variantArrayRows = `
  select [i, i + 1, i + 2]::VARIANT as v from range(10, 70, 10) t(i)`;

// Each row has its own keys, so that reading another row's keys shows.
const variantObjectRows = `
  select v from (values
    (0, {'a': 1, 'b': 'one'}::VARIANT),
    (1, {'c': 2, 'd': [20, 21]}::VARIANT),
    (2, {'e': 3, 'f': 'three'}::VARIANT),
    (3, {'g': 4, 'h': {'i': 40, 'j': 'four'}}::VARIANT),
    (4, {'k': 5, 'l': [50, 51, 52]}::VARIANT),
    (5, {'m': 6, 'n': 'a string longer than twelve bytes'}::VARIANT)
  ) t(i, v) order by i`;

test('flushing a VARIANT vector or its slice keeps the other rows', async () => {
  await withConnection(async (connection) => {
    for (const sql of [variantArrayRows, variantObjectRows]) {
      await assertFlushKeepsOtherRows(connection, sql, shortVariant);
      await assertFlushKeepsOtherRows(connection, sql, longVariant);
    }
  });
});

test('flushing a STRUCT with a VARIANT entry keeps the other rows', async () => {
  await withConnection(async (connection) => {
    for (const rows of [variantArrayRows, variantObjectRows]) {
      const sql = `select {'v': v, 'n': 1} as v from (${rows})`;
      for (const v of [shortVariant, longVariant]) {
        await assertFlushKeepsOtherRows(connection, sql, structValue({ v, n: 2 }));
      }
    }
  });
});

test('flushing a VARIANT slice stores the rows written through other slices', async () => {
  await withConnection(async (connection) => {
    // The written row is replaced, whether or not it was NULL.
    for (const row2 of ['[30, 31]::VARIANT', 'NULL::VARIANT']) {
      const sql = `
        select v from (values
          (0, [10, 11]::VARIANT),
          (1, 'a string longer than twelve bytes'::VARIANT),
          (2, ${row2}),
          (3, {'a': 40}::VARIANT)
        ) t(i, v) order by i`;
      for (const written of [shortVariant, longVariant, null]) {
        const expected = (await queryRows(connection, sql)).map(([v]) => v);
        expected[2] = written;
        const flushers: [string, (parent: DuckDBVector) => DuckDBVector][] = [
          ['slice before', (parent) => parent.slice(0, 1)],
          ['slice after', (parent) => parent.slice(3, 1)],
          ['slice of a slice', (parent) => parent.slice(0, 2).slice(1, 1)],
          ['empty slice', (parent) => parent.slice(0, 0)],
        ];
        for (const [name, flusher] of flushers) {
          const chunk = (await connection.run(sql)).getChunk(0);
          const parent = chunk.getColumnVector(0);
          parent.slice(2, 1).setItem(0, written);
          flusher(parent).flush();
          const message = `${row2} replaced by ${written}, flushed by ${name}`;
          expect(parent.toArray(), message).toEqual(expected);
          await storeChunk(connection, VARIANT, chunk);
          expect(
            (await queryRows(connection, 'select v from t')).map(([v]) => v),
            message
          ).toEqual(expected);
        }
      }
    }
  });
});

test('flushing a slice of a new VARIANT vector stores the unset rows as NULL', async () => {
  await withConnection(async (connection) => {
    const structWithVariant = STRUCT({ v: VARIANT });
    for (const type of [VARIANT, structWithVariant]) {
      const chunk = DuckDBDataChunk.create([type], 5);
      // A new vector's memory is uninitialized. Give each row the same list
      // entries, which reach past the end of the empty lists.
      const column = duckdb.data_chunk_get_vector(chunk.chunk, 0);
      const variant =
        type === VARIANT ? column : duckdb.struct_vector_get_child(column, 0);
      const entries = new BigUint64Array(5 * 2).fill(1n);
      for (let listIndex = 0; listIndex < 3; listIndex++) {
        duckdb.copy_data_to_vector(
          duckdb.struct_vector_get_child(variant, listIndex),
          0,
          entries.buffer,
          0,
          entries.byteLength
        );
      }

      const wrap = (v: DuckDBValue) =>
        type === VARIANT ? v : structValue({ v });
      const vector = chunk.getColumnVector(0);
      const slice = vector.slice(1, 2);
      slice.setItem(0, wrap(shortVariant));
      slice.flush();
      const expected = [null, shortVariant, null, null, null].map(wrap);
      expect(vector.toArray()).toEqual(expected);
      expect(slice.toArray()).toEqual(expected.slice(1, 3));
      await storeChunk(connection, type, chunk);
      expect(
        (await queryRows(connection, 'select v from t')).map(([v]) => v)
      ).toEqual(expected);
    }
  });
});

// Types whose slices flush only their own rows, with two values of each.
const ownRowsTypes: [string, string, string][] = [
  ['INTEGER', '1', '2'],
  ['BIGINT', '1', '2'],
  ['BOOLEAN', 'false', 'true'],
  ['DOUBLE', '1.5', '2.5'],
  ['HUGEINT', '1', '2'],
  ['UUID', 'uuid()', 'uuid()'],
  ["ENUM('x', 'y')", "'x'", "'y'"],
  ['VARCHAR', "'short'", "'a string longer than twelve bytes'"],
  ['BLOB', "'short'", "'a blob longer than twelve bytes'"],
  ['INTEGER[2]', '[1, 2]', '[3, 4]'],
  ['VARCHAR[2]', "['a', 'b']", "['a string longer than twelve bytes', 'c']"],
  [
    'STRUCT(a INTEGER, s VARCHAR)',
    "{'a': 1, 's': 'short'}",
    "{'a': 2, 's': 'a string longer than twelve bytes'}",
  ],
  ['TUPLE(INTEGER, VARCHAR)', "row(1, 'a')", "row(2, 'b')"],
  [
    'UNION(n INTEGER, s VARCHAR)',
    'union_value(n := 1)',
    "union_value(s := 'a string longer than twelve bytes')",
  ],
];

// Types with a LIST, MAP or VARIANT inside, whose slices flush the whole vector.
const wholeVectorTypes: [string, string, string][] = [
  ['INTEGER[]', '[1]', '[2, 3]'],
  ['INTEGER[][2]', '[[1], [2, 3]]', '[[4, 5], []]'],
  [
    'STRUCT(a INTEGER, l INTEGER[])',
    "{'a': 1, 'l': [1]}",
    "{'a': 2, 'l': [2, 3]}",
  ],
  ['TUPLE(INTEGER, INTEGER[])', 'row(1, [1])', 'row(2, [2, 3])'],
  [
    'STRUCT(a INTEGER, s STRUCT(b VARCHAR, v VARIANT))',
    "{'a': 1, 's': {'b': 'x', 'v': 1::VARIANT}}",
    "{'a': 2, 's': {'b': 'y', 'v': [2, 3]::VARIANT}}",
  ],
  [
    'STRUCT(a INTEGER, l INTEGER[])[2]',
    "[{'a': 1, 'l': [1]}, {'a': 2, 'l': []}]",
    "[{'a': 3, 'l': []}, {'a': 4, 'l': [2, 3]}]",
  ],
  [
    'UNION(n INTEGER, l INTEGER[])',
    'union_value(n := 1)',
    'union_value(l := [2, 3])',
  ],
  [
    'STRUCT(a INTEGER, u UNION(n INTEGER, l INTEGER[]))',
    "{'a': 1, 'u': union_value(n := 1)}",
    "{'a': 2, 'u': union_value(l := [2, 3])}",
  ],
  [
    'STRUCT(a INTEGER, m MAP(INTEGER, VARCHAR))',
    "{'a': 1, 'm': map([1], ['x'])}",
    "{'a': 2, 'm': map([2, 3], ['y', 'z'])}",
  ],
];

test('flushing a slice never stores half of another slice\'s write', async () => {
  await withConnection(async (connection) => {
    for (const [types, flushesWholeVector] of [
      [ownRowsTypes, false],
      [wholeVectorTypes, true],
    ] as const) {
      for (const [type, a, b] of types) {
        await connection.run(`create or replace table src as
          select i, v from (values
            (0, (${a})::${type}), (1, (${b})::${type}), (2, null)
          ) t(i, v)`);
        const rows = await queryRows(
          connection,
          'select v from src order by i'
        );
        const [valueA, valueB, valueNull] = rows.map(([v]) => v);
        for (const [from, oldValue, newValue] of [
          ['a value to a value', valueA, valueB],
          ['NULL to a value', valueNull, valueB],
          ['a value to NULL', valueA, valueNull],
        ] as const) {
          const oldRow = oldValue === null ? 2 : 0;
          const chunk = (
            await connection.run(`
              select v from src join (values (0, 0), (1, 1), (2, ${oldRow}), (3, 1))
                o(position, i) using (i)
              order by position`)
          ).getChunk(0);
          const parent = chunk.getColumnVector(0);
          const written = parent.slice(2, 1);
          written.setItem(0, newValue);

          const check = async (row2: DuckDBValue, when: string) => {
            await storeChunk(connection, parent.type, chunk);
            // The NULL check is in SQL, because reading a UNION in JS also
            // returns null for a non-NULL row with a NULL tag.
            const stored = await queryRows(
              connection,
              'select v, v is null from t order by rowid'
            );
            expect(stored, `${type}, ${from}, ${when}`).toEqual(
              [valueA, valueB, row2, valueB].map((v) => [v, v === null])
            );
          };
          for (const other of [parent.slice(0, 2), parent.slice(3, 1)]) {
            other.flush();
            await check(
              flushesWholeVector ? newValue : oldValue,
              'another slice flushed'
            );
          }
          written.flush();
          await check(newValue, 'both slices flushed');
          expect(parent.getItem(2), `${type}, ${from}`).toEqual(newValue);
        }
      }
    }
  });
});

test('flushing a slice of any scalar type leaves other rows alone', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    const types = (await cases(connection)).map(
      ([type, a, b]) => [String(type), type, a, b] as const
    );
    for (const [name, expression] of fixedWidthTypes) {
      const source = await connection.runAndReadAll(
        `select ${expression} as v from range(1, 3) t(i)`
      );
      const [[a], [b]] = source.getRows();
      types.push([name, source.columnType(0), a, b]);
    }
    for (const [name, type, a, b] of types) {
      const chunk = DuckDBDataChunk.create([type]);
      chunk.setRows([[a], [a], [null], [b]]);
      chunk.rowCount = 4; // drop the wrappers setRows used
      const parent = chunk.getColumnVector(0);
      const nullSlice = parent.slice(1, 1);
      nullSlice.setItem(0, null);
      const valueSlice = parent.slice(2, 1);
      valueSlice.setItem(0, b);

      const assertStored = async (expected: DuckDBValue[]) => {
        await storeChunk(connection, name, chunk);
        const rows = await queryRows(connection, 'select v from t');
        expect(rows.map(([v]) => String(v)), name).toEqual(
          expected.map(String)
        );
      };
      parent.slice(0, 1).flush();
      await assertStored([a, a, null, b]);
      nullSlice.flush();
      await assertStored([a, null, null, b]);
      valueSlice.flush();
      await assertStored([a, null, b, b]);
    }
  });
});

test('flushing a slice stores only its own rows\' NULLs', async () => {
  await withConnection(async (connection) => {
    // The first and last rows of the slices are within a byte, at the end of
    // a byte, and at the end of a 64-bit word.
    for (const [offset, length] of [
      [0, 3],
      [3, 2],
      [5, 11],
      [8, 8],
      [60, 9],
      [64, 64],
      [70, 60],
      [128, 2],
      [40, 0],
      [125, 100], // past the end of the vector and of its validity mask
    ]) {
      for (const hasNulls of [false, true]) {
        const wasNull = (i: number) => hasNulls && i % 3 === 0;
        const chunk = (
          await connection.run(`
            select case when ${hasNulls} and i % 3 = 0 then null else i::INTEGER end
            from range(130) t(i)`)
        ).getChunk(0);
        const parent = chunk.getColumnVector(0);
        // Swap NULLs and values in every row, but flush only the slice.
        for (let i = 0; i < 130; i++) {
          parent.setItem(i, wasNull(i) ? i : null);
        }
        parent.slice(offset, length).flush();
        await storeChunk(connection, INTEGER, chunk);
        const expected = Array.from({ length: 130 }, (_, i) => {
          const inSlice = i >= offset && i < offset + length;
          return wasNull(i) === inSlice ? i : null;
        });
        expect(
          (await queryRows(connection, 'select v from t')).map(([v]) => v),
          `rows ${offset} to ${offset + length}, NULLs before: ${hasNulls}`
        ).toEqual(expected);
      }
    }
  });
});

test('a string vector and its slices see each other\'s writes', async () => {
  await withConnection(async (connection) => {
    for (const [type, short, long] of await cases(connection)) {
      await assertSliceWrites(connection, type, short, long);
    }
  });
});

test('a LIST vector and its slices see each other\'s writes', async () => {
  await withConnection(async (connection) => {
    await assertSliceWrites(
      connection,
      LIST(INTEGER),
      listValue([1]),
      listValue([2, 3])
    );
    await assertSliceWrites(
      connection,
      LIST(VARCHAR),
      listValue(['a']),
      listValue(['a string longer than twelve bytes', 'b'])
    );
  });
});

test('a MAP vector and its slices see each other\'s writes', async () => {
  await withConnection(async (connection) => {
    await assertSliceWrites(
      connection,
      MAP(VARCHAR, INTEGER),
      mapValue([{ key: 'a', value: 1 }]),
      mapValue([
        { key: 'b', value: 2 },
        { key: 'c', value: null },
      ])
    );
  });
});

test('a MAP reads the stored values again after a slice flushes', () => {
  const chunk = DuckDBDataChunk.create([MAP(VARCHAR, FLOAT)]);
  const original = mapValue([{ key: 'a', value: 1 }]);
  chunk.setRows([[original], [original], [original]]);
  const parent = chunk.getColumnVector(0);
  const slice = parent.slice(1, 2);
  const updated = mapValue([{ key: 'b', value: 0.1 }]);
  parent.setItem(0, updated);
  slice.setItem(0, mapValue([]));
  slice.setItem(1, updated);
  slice.setItem(1, null);
  expect(parent.toArray()).toEqual([updated, mapValue([]), null]);
  slice.flush();
  expect(parent.toArray()).toEqual([
    mapValue([{ key: 'b', value: Math.fround(0.1) }]),
    mapValue([]),
    null,
  ]);
});

// Slice bounds. An SQL expression for every vector class, for `i` in 1..5.
const everyType: [string, string][] = [
  ...fixedWidthTypes,
  ...[...ownRowsTypes, ...wholeVectorTypes].map(
    ([type, a, b]): [string, string] => [
      type,
      `case when i % 2 = 0 then (${a})::${type} else (${b})::${type} end`,
    ]
  ),
  ['BIT', "repeat('01', i::INTEGER)::BIT"],
  ['BIGNUM', 'i::BIGNUM'],
  ['GEOMETRY', "('POINT(' || i || ' 2)')::GEOMETRY"],
  ['MAP', "map([i], ['x'])"],
  ['VARIANT', 'i::VARIANT'],
  // Has no entry vectors, so only the STRUCT vector itself can check an index.
  ['STRUCT()', 'struct_pack()'],
  ['SQLNULL', 'null'],
];

test('a slice of any type stops at the end of what it was cut from', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    for (const [name, expression] of everyType) {
      const result = await connection.run(
        `select ${expression} as v from range(1, 6) t(i)`
      );
      const vector = result.getChunk(0).getColumnVector(0);
      const items = vector.toArray();
      expect(items.length, name).toBe(5);
      for (const [slice, start, end] of [
        [vector.slice(3, 5), 3, 5],
        [vector.slice(0, 100), 0, 5],
        [vector.slice(5, 2), 5, 5],
        [vector.slice(20, 2), 5, 5],
        // Rows 3 and 4 exist, but are outside the inner slice.
        [vector.slice(0, 3).slice(1, 4), 1, 3],
        [vector.slice(0, 3).slice(4, 1), 3, 3],
      ] as const) {
        const label = `${name}, rows ${start} to ${end}`;
        expect(slice.constructor, label).toBe(vector.constructor);
        expect(slice.itemCount, label).toBe(end - start);
        expect(slice.toArray(), label).toEqual(items.slice(start, end));
      }
    }
  });
});

test('a slice of any type rejects a negative or fractional range', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    for (const [name, expression] of everyType) {
      const result = await connection.run(
        `select ${expression} as v from range(1, 6) t(i)`
      );
      const vector = result.getChunk(0).getColumnVector(0);
      // Row -1 of the second is row 1 of the whole vector.
      for (const target of [vector, vector.slice(2, 3)]) {
        for (const invalid of [-1, 1.5, NaN, Infinity]) {
          expect(() => target.slice(invalid, 1), name).toThrowError(
            new RangeError(
              `slice offset must be a non-negative integer: ${invalid}`
            )
          );
          expect(() => target.slice(1, invalid), name).toThrowError(
            new RangeError(
              `slice length must be a non-negative integer: ${invalid}`
            )
          );
        }
      }
    }
  });
});

/**
 * Returns a vector of five rows, of which rows 1 and 3 are NULL, and slices of
 * it, each with a name and some indexes that are not one of its rows.
 */
function targetsAndRowsOutside(
  vector: DuckDBVector
): [string, DuckDBVector, number[]][] {
  const notRows = [0.5, 1.5, NaN, Infinity, -Infinity];
  return [
    // Row 5 has a bit in the validity mask, but row 64 does not.
    ['whole vector', vector, [-1, 5, 64, ...notRows]],
    // Row 3 is NULL and row 4 is not.
    ['first rows', vector.slice(0, 3), [-1, 3, 4, 5, 64, ...notRows]],
    // Row -1 is row 1, and row 2 is row 4.
    ['middle rows', vector.slice(2, 2), [-2, -1, 2, 3, 64, ...notRows]],
    [
      'slice of a slice',
      vector.slice(1, 3).slice(1, 1),
      [-2, -1, 1, 2, ...notRows],
    ],
    ['no rows', vector.slice(2, 0), [-1, 0, 1, ...notRows]],
  ];
}

test('setItem of any type rejects a row outside the vector or slice', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    for (const [name, expression] of everyType) {
      const source = `select case when i not in (2, 4) then ${expression} end as v
        from range(1, 6) t(i)`;
      const chunk = (await connection.run(source)).getChunk(0);
      const vector = chunk.getColumnVector(0);
      const items = vector.toArray();
      // Rows 1 and 3 are NULL, so a stray write of a value or a NULL shows.
      expect(items.map((item) => item === null), name).toEqual(
        name === 'SQLNULL'
          ? [true, true, true, true, true]
          : [false, true, false, true, false]
      );
      const targets = targetsAndRowsOutside(vector);
      for (const [part, target, outside] of targets) {
        for (const index of outside) {
          for (const value of [items[0], null]) {
            expect(
              () => target.setItem(index, value),
              `${name}, ${part}, row ${index}`
            ).toThrowError(
              new RangeError(
                `item index must be a non-negative integer less than ${target.itemCount}: ${index}`
              )
            );
          }
        }
        expect(vector.toArray(), `${name}, ${part}`).toEqual(items);
      }
      for (const [, target] of targets) {
        target.flush();
      }
      expect(vector.toArray(), `${name}, flushed`).toEqual(items);

      await connection.run(
        `create or replace table t as from (${source}) limit 0`
      );
      const appender = await connection.createAppender('t');
      appender.appendDataChunk(chunk);
      appender.closeSync();
      expect(
        await queryRows(connection, 'select v, v is null from t order by rowid'),
        `${name}, stored`
      ).toEqual(items.map((item) => [item, item === null]));
    }
  });
});

test('getItem of any type rejects a row outside the vector or slice', async () => {
  await withConnection(async (connection) => {
    await createEnumTypes(connection);
    for (const [name, expression] of everyType) {
      const source = `select case when i not in (2, 4) then ${expression} end as v
        from range(1, 6) t(i)`;
      const chunk = (await connection.run(source)).getChunk(0);
      const vector = chunk.getColumnVector(0);
      // Some types cache the rows they have read or written, and share them with
      // slices.
      // Read the expected rows from another vector, so none are cached yet.
      const items = new DuckDBDataChunk(chunk.chunk)
        .getColumnVector(0)
        .toArray();
      for (const when of ['before reading', 'after reading', 'after writing']) {
        if (when === 'after writing') {
          items.forEach((item, i) => vector.setItem(i, item));
        }
        for (const [part, target, outside] of targetsAndRowsOutside(vector)) {
          for (const index of outside) {
            expect(
              () => target.getItem(index),
              `${name}, ${part}, row ${index}, ${when}`
            ).toThrowError(
              new RangeError(
                `item index must be a non-negative integer less than ${target.itemCount}: ${index}`
              )
            );
          }
        }
        expect(vector.toArray(), `${name}, ${when}`).toEqual(items);
      }
    }
  });
});

// Every method other than `getItem` that reads one row, with a type that has it.
const rowReaders: [
  string,
  string,
  (vector: DuckDBVector, index: number) => unknown,
][] = [
  ...(
    ['isItemValid', 'getEntryOffset', 'getEntryLength', 'getItemVector'] as const
  ).map((method): (typeof rowReaders)[number] => [
    `LIST ${method}`,
    '[i, i + 1]',
    (vector, index) => (vector as DuckDBListVector)[method](index),
  ]),
  [
    'STRUCT isItemValid',
    "{'a': i}",
    (vector, index) => (vector as DuckDBStructVector).isItemValid(index),
  ],
  [
    'STRUCT getItemValue',
    "{'a': i}",
    (vector, index) => (vector as DuckDBStructVector).getItemValue(index, 0),
  ],
  [
    'tuple getItemValue',
    'row(i)',
    (vector, index) => (vector as DuckDBTupleVector).getItemValue(index, 0),
  ],
  [
    'BLOB getItemBytes',
    "('b' || i)::BLOB",
    (vector, index) => (vector as DuckDBBlobVector).getItemBytes(index),
  ],
  ...['DECIMAL(4,1)', 'DECIMAL(9,1)', 'DECIMAL(18,1)', 'DECIMAL(38,1)'].map(
    (type): (typeof rowReaders)[number] => [
      `${type} getScaledValue`,
      `i::${type}`,
      (vector, index) => (vector as DuckDBDecimal16Vector).getScaledValue(index),
    ]
  ),
  ...['HUGEINT', 'UHUGEINT'].map((type): (typeof rowReaders)[number] => [
    `${type} getDouble`,
    `i::${type}`,
    (vector, index) => (vector as DuckDBHugeIntVector).getDouble(index),
  ]),
];

test('every row reader rejects a row outside the vector or slice', async () => {
  await withConnection(async (connection) => {
    for (const [name, expression, read] of rowReaders) {
      const result = await connection.run(
        `select case when i not in (2, 4) then ${expression} end as v
         from range(1, 6) t(i)`
      );
      const vector = result.getChunk(0).getColumnVector(0);
      // Some types cache the rows they have read, and share them with slices.
      for (const when of ['before reading', 'after reading']) {
        for (const [part, target, outside] of targetsAndRowsOutside(vector)) {
          for (const index of outside) {
            expect(
              () => read(target, index),
              `${name}, ${part}, row ${index}, ${when}`
            ).toThrowError(
              new RangeError(
                `item index must be a non-negative integer less than ${target.itemCount}: ${index}`
              )
            );
          }
          for (let index = 0; index < target.itemCount; index++) {
            expect(() => read(target, index), name).not.toThrow();
          }
        }
        vector.toArray();
      }
    }
  });
});

test('reading one row of a chunk rejects a row outside the chunk', () => {
  const chunk = DuckDBDataChunk.create([INTEGER, LIST(INTEGER)]);
  chunk.setRows([[1, listValue([2])]]);
  expect(chunk.getRowValues(0)).toEqual([1, listValue([2])]);
  for (const index of [-1, 1, 0.5]) {
    expect(() => chunk.getRowValues(index)).toThrow(RangeError);
  }
});

test('reading a chunk by row stops if a callback removes the rows', () => {
  for (const read of [
    (chunk: DuckDBDataChunk, removeRows: () => void) =>
      chunk.visitRowMajor(removeRows),
    (chunk: DuckDBDataChunk, removeRows: () => void) =>
      chunk.visitRows(removeRows),
  ]) {
    const chunk = DuckDBDataChunk.create([INTEGER]);
    chunk.setRows([[1], [2], [3]]);
    let calls = 0;
    expect(() =>
      read(chunk, () => {
        calls++;
        chunk.rowCount = 1;
      })
    ).toThrow(RangeError);
    expect(calls).toBe(1);
  }
});

test('a vector class outside this package needs only the public getItem', () => {
  class CountingVector extends DuckDBVector<number> {
    public override get type() {
      return INTEGER;
    }
    public override get itemCount() {
      return 3;
    }
    public override getItem(itemIndex: number) {
      return itemIndex * 10;
    }
    public override setItem() {}
    public override flush() {}
    protected override sliceRows() {
      return this;
    }
  }
  expect(new CountingVector().toArray()).toEqual([0, 10, 20]);
});

test('writing part of a STRUCT or tuple row rejects a row outside the slice', async () => {
  await withConnection(async (connection) => {
    for (const expression of [
      "{'a': i::INTEGER, 's': 's' || i, 'l': [i]}",
      "row(i::INTEGER, 's' || i, [i])",
    ]) {
      const result = await connection.run(
        `select case when i != 3 then ${expression} end as v from range(5) t(i)`
      );
      const vector = result.getChunk(0).getColumnVector(0) as
        | DuckDBStructVector
        | DuckDBTupleVector;
      const items = vector.toArray();
      const slice = vector.slice(1, 2);
      for (const index of [-1, 2, 3, 0.5]) {
        const error = new RangeError(
          `item index must be a non-negative integer less than 2: ${index}`
        );
        for (const [entryIndex, value] of [
          [0, 9],
          [1, 'other'],
          [2, listValue([9n])],
        ] as const) {
          expect(() => slice.setItemValue(index, entryIndex, value)).toThrowError(
            error
          );
        }
        if (slice instanceof DuckDBStructVector) {
          expect(() => slice.setItemValid(index, true)).toThrowError(error);
          expect(() => slice.setItemValid(index, false)).toThrowError(error);
        }
      }
      expect(vector.toArray()).toEqual(items);
    }
  });
});

test('flushing a slice that runs past the end stores only its rows', async () => {
  await withConnection(async (connection) => {
    for (const [type, a, b] of ownRowsTypes) {
      const chunk = (
        await connection.run(`
          select case when i % 2 = 0 then (${a})::${type} end as v
          from range(5) t(i)`)
      ).getChunk(0);
      const vector = chunk.getColumnVector(0);
      const before = vector.toArray();
      const [[value]] = await queryRows(connection, `select (${b})::${type}`);
      // Swap NULLs and values in every row, but flush only rows 1 and 2.
      const after = before.map((item) => (item === null ? value : null));
      after.forEach((item, i) => vector.setItem(i, item));
      vector.slice(0, 3).slice(1, 4).flush();

      await storeChunk(connection, vector.type, chunk);
      const stored = await queryRows(
        connection,
        'select v, v is null from t order by rowid'
      );
      expect(stored, type).toEqual(
        [before[0], after[1], after[2], before[3], before[4]].map((v) => [
          v,
          v === null,
        ])
      );
    }
  });
});

test('a LIST flushes when a row that was never set has garbage entries', () => {
  for (const [type, item] of [
    [INTEGER, 1],
    [BOOLEAN, true],
    [VARCHAR, 'a'],
    [LIST(BOOLEAN), listValue([true])],
  ] as [DuckDBType, DuckDBValue][]) {
    const chunk = DuckDBDataChunk.create([LIST(type)], 2);
    // A new vector's memory is uninitialized; fill it to make that repeatable.
    const garbage = new BigUint64Array(4).fill(0x7f7f7f7f7f7fn);
    duckdb.copy_data_to_vector(
      duckdb.data_chunk_get_vector(chunk.chunk, 0),
      0,
      garbage.buffer,
      0,
      garbage.byteLength
    );
    const vector = chunk.getColumnVector(0);
    vector.setItem(0, listValue([item]));
    vector.flush();
    expect(vector.toArray(), String(type)).toEqual([
      listValue([item]),
      listValue([]),
    ]);
  }
});

test('a MAP reads a row that was never set and has garbage entries', () => {
  const chunk = DuckDBDataChunk.create([MAP(VARCHAR, INTEGER)], 2);
  const garbage = new BigUint64Array(4).fill(0x7f7f7f7f7f7fn);
  duckdb.copy_data_to_vector(
    duckdb.data_chunk_get_vector(chunk.chunk, 0),
    0,
    garbage.buffer,
    0,
    garbage.byteLength
  );
  const vector = chunk.getColumnVector(0);
  const item = mapValue([{ key: 'a', value: 1 }]);
  vector.setItem(0, item);
  expect(vector.toArray()).toEqual([item, mapValue([])]);
  vector.flush();
  expect(vector.toArray()).toEqual([item, mapValue([])]);
});

test('NULL LIST and MAP rows are read in the right rows of a slice', async () => {
  await withConnection(async (connection) => {
    for (const [type, expression] of [
      ['LIST', "[i, i + 1]"],
      ['MAP', "map([i], ['x'])"],
    ]) {
      // NULLs at uneven positions, so reading the wrong row is noticed.
      const isNull = [false, true, false, false, true, true, false, true];
      const result = await connection.run(
        `select case when i not in (1, 4, 5, 7) then ${expression} end as v
         from range(8) t(i)`
      );
      const vector = result.getChunk(0).getColumnVector(0);
      // Read the slices first: LIST rows are cached once they are read.
      const slices = [
        [vector.slice(1, 6), 1],
        [vector.slice(3, 5), 3],
        [vector.slice(1, 7).slice(2, 4), 3],
      ] as const;
      const read = slices.map(([slice]) => slice.toArray());
      const items = vector.toArray();
      expect(items.map((item) => item === null), type).toEqual(isNull);
      slices.forEach(([slice, start], i) => {
        expect(read[i], `${type} from row ${start}`).toEqual(
          items.slice(start, start + slice.itemCount)
        );
      });
    }
  });
});

test('a LIST\'s rows can be read directly from its child vector', async () => {
  await withConnection(async (connection) => {
    const result = await connection.run(
      `select case when i not in (1, 4, 5) then range(i) end as v
       from range(8) t(i)`
    );
    const vector = result.getChunk(0).getColumnVector(0) as DuckDBListVector;
    const readDirectly = (list: DuckDBListVector) =>
      Array.from({ length: list.itemCount }, (_, row) => {
        if (!list.isItemValid(row)) {
          return null;
        }
        const start = list.getEntryOffset(row);
        return listValue(
          Array.from({ length: list.getEntryLength(row) }, (_, i) =>
            list.childVector.getItem(start + i)
          )
        );
      });
    const slice = vector.slice(2, 5);
    const inner = slice.slice(1, 3);
    for (const list of [vector, slice, inner]) {
      expect(readDirectly(list)).toEqual(list.toArray());
    }
    // A flush moves the elements, and makes them match the writes again.
    slice.setItem(2, listValue([8n, 9n])); // row 4, which was NULL
    vector.setItem(3, null);
    vector.flush();
    for (const list of [vector, slice, inner]) {
      expect(readDirectly(list)).toEqual(list.toArray());
    }
    expect(inner.toArray()).toEqual([null, listValue([8n, 9n]), null]);
  });
});
