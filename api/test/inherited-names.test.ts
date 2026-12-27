import { assert, describe, expect, test } from 'vitest';
import {
  DuckDBDataChunk,
  DuckDBStructType,
  DuckDBStructValue,
  DuckDBValue,
  DuckDBVariantValue,
  INTEGER,
  STRUCT,
  VARCHAR,
  VARIANT,
  jsToDuckDBValue,
  structValue,
} from '../src';
import { withConnection } from './util/testHelpers';

// Column and entry names can be the same as a property that every object
// inherits. Assigning to '__proto__' sets an object's prototype, or does
// nothing, and looking up a name such as 'toString' finds a function.

/** An object with an own property for each entry, even '__proto__'. */
function ownProperties<T>(...entries: [string, T][]): Record<string, T> {
  return Object.fromEntries(entries);
}

/** Asserts that an object has just the given own properties, in order. */
function assertOwnProperties(
  object: object,
  ...expected: [string, unknown][]
) {
  assert.deepEqual(Object.entries(object), expected);
  assert.strictEqual(Object.getPrototypeOf(object), Object.prototype);
}

const STRUCT_TYPE = new DuckDBStructType(
  ['a', '__proto__', 'toString'],
  [INTEGER, INTEGER, INTEGER]
);
const ENTRIES: [string, number][] = [
  ['a', 1],
  ['__proto__', 2],
  ['toString', 3],
];
const STRUCT_SQL = `{'a': 1, '__proto__': 2, 'toString': 3}`;

describe('STRUCT entries named like inherited properties', () => {
  test('indexForEntry and typeForEntry', () => {
    assert.strictEqual(STRUCT_TYPE.indexForEntry('__proto__'), 1);
    assert.strictEqual(STRUCT_TYPE.typeForEntry('__proto__'), INTEGER);
    const other = STRUCT({ a: INTEGER });
    for (const name of ['__proto__', 'toString', 'constructor']) {
      assert.isUndefined(other.indexForEntry(name));
      assert.isUndefined(other.typeForEntry(name));
    }
  });

  test('read', async () => {
    await withConnection(async (connection) => {
      const reader = await connection.runAndReadAll(`select ${STRUCT_SQL}`);
      const value = reader.getRows()[0][0] as DuckDBStructValue;
      assertOwnProperties(value.entries, ...ENTRIES);
      assert.equal(value.toString(), STRUCT_SQL);
      assertOwnProperties(reader.getRowsJS()[0][0] as object, ...ENTRIES);
      assertOwnProperties(reader.getRowsJson()[0][0] as object, ...ENTRIES);
    });
  });

  test('read from a VARIANT', async () => {
    await withConnection(async (connection) => {
      const reader = await connection.runAndReadAll(
        `select ${STRUCT_SQL}::variant`
      );
      const { value, type } = reader.getRows()[0][0] as DuckDBVariantValue;
      const byName = (a: [string, unknown], b: [string, unknown]) =>
        a[0] < b[0] ? -1 : 1;
      const expected = [...ENTRIES].sort(byName);
      const { entries } = value as DuckDBStructValue;
      assert.deepEqual(Object.entries(entries).sort(byName), expected);
      assert.sameMembers(
        [...(type as DuckDBStructType).entryNames],
        ENTRIES.map(([name]) => name)
      );
      const js = reader.getRowsJS()[0][0] as object;
      assert.deepEqual(Object.entries(js).sort(byName), expected);
    });
  });

  test('bind, with and without a type', async () => {
    await withConnection(async (connection) => {
      const value = structValue(ownProperties<DuckDBValue>(...ENTRIES));
      for (const types of [[STRUCT_TYPE], undefined]) {
        const reader = await connection.runAndReadAll(
          'select ($1)::varchar',
          [value],
          types
        );
        assert.deepEqual(reader.getRows(), [[STRUCT_SQL]]);
      }
    });
  });

  test('write through a data chunk', () => {
    const chunk = DuckDBDataChunk.create([STRUCT_TYPE]);
    chunk.setRows([[structValue(ownProperties<DuckDBValue>(...ENTRIES))]]);
    const value = chunk.getRows()[0][0] as DuckDBStructValue;
    assertOwnProperties(value.entries, ...ENTRIES);
  });

  test('convert from JS', () => {
    const value = jsToDuckDBValue(ownProperties(...ENTRIES), STRUCT_TYPE);
    assertOwnProperties((value as DuckDBStructValue).entries, ...ENTRIES);
  });

  test('missing entries', () => {
    for (const name of ['__proto__', 'toString']) {
      const type = new DuckDBStructType(['a', name], [INTEGER, VARCHAR]);
      expect(() => jsToDuckDBValue({ a: 1 }, type)).toThrowError(
        new Error(`Missing entry for struct key: ${name}`)
      );
      // A data chunk stores NULL for a missing entry.
      const chunk = DuckDBDataChunk.create([type]);
      chunk.setRows([[structValue({ a: 1 })]]);
      const value = chunk.getRows()[0][0] as DuckDBStructValue;
      assertOwnProperties(value.entries, ['a', 1], [name, null]);
    }
  });

  test('a data chunk stores NULL for a missing VARIANT entry', () => {
    const type = STRUCT({ a: INTEGER, v: VARIANT });
    const chunk = DuckDBDataChunk.create([type]);
    chunk.setRows([[structValue({ a: 1 })]]);
    const value = chunk.getRows()[0][0] as DuckDBStructValue;
    assertOwnProperties(value.entries, ['a', 1], ['v', null]);
  });

  test('inherited entries are still read', () => {
    class Point {
      get x() {
        return 1;
      }
    }
    const cases: [string, object][] = [
      ['x', new Point()],
      ['constructor', Object.create({ constructor: 1 })],
    ];
    for (const [name, object] of cases) {
      const entries = object as Record<string, number>;
      const type = STRUCT({ [name]: INTEGER });
      const converted = jsToDuckDBValue(entries, type) as DuckDBStructValue;
      assertOwnProperties(converted.entries, [name, 1]);

      const chunk = DuckDBDataChunk.create([type]);
      chunk.setRows([[structValue(entries)]]);
      const written = chunk.getRows()[0][0] as DuckDBStructValue;
      assertOwnProperties(written.entries, [name, 1]);
    }
  });

  test('a string is not a STRUCT', () => {
    for (const name of ['length', '0', 'toString']) {
      expect(() =>
        // @ts-expect-error a string is not a STRUCT input
        jsToDuckDBValue('hello', STRUCT({ [name]: INTEGER }))
      ).toThrowError(TypeError);
    }
  });
});

describe('columns named like inherited properties', () => {
  const sql = 'select 1 as a, 2 as "__proto__", 3 as "toString"';
  const columns = ENTRIES.map(([name, value]): [string, number[]] => [
    name,
    [value],
  ]);

  test('row objects', async () => {
    await withConnection(async (connection) => {
      const reader = await connection.runAndReadAll(sql);
      assertOwnProperties(reader.getRowObjects()[0], ...ENTRIES);
      assertOwnProperties(reader.getRowObjectsJS()[0], ...ENTRIES);
      assertOwnProperties(reader.getRowObjectsJson()[0], ...ENTRIES);
    });
  });

  test('columns objects', async () => {
    await withConnection(async (connection) => {
      const reader = await connection.runAndReadAll(sql);
      assertOwnProperties(reader.getColumnsObject(), ...columns);
      assertOwnProperties(reader.getColumnsObjectJS(), ...columns);
      assertOwnProperties(reader.getColumnsObjectJson(), ...columns);
    });
  });

  test('columns object of a data chunk', () => {
    const chunk = DuckDBDataChunk.create([INTEGER, INTEGER, INTEGER]);
    chunk.setRows([[1, 2, 3]]);
    const names = ENTRIES.map(([name]) => name);
    assertOwnProperties(chunk.getColumnsObject(names), ...columns);
  });

  test('a value does not become the prototype of its row object', async () => {
    await withConnection(async (connection) => {
      const reader = await connection.runAndReadAll(
        `select {'x': 1} as "__proto__"`
      );
      const [row] = reader.getRowObjectsJS();
      assertOwnProperties(row, ['__proto__', { x: 1 }]);
      assert.isUndefined(row.x);
    });
  });

  test('duplicate names', async () => {
    await withConnection(async (connection) => {
      for (const name of ['__proto__', 'toString']) {
        const reader = await connection.runAndReadAll(
          `select 1 as "${name}", 2 as "${name}"`
        );
        assert.deepEqual(reader.deduplicatedColumnNames(), [name, `${name}:1`]);
        assertOwnProperties(
          reader.getRowObjects()[0],
          [name, 1],
          [`${name}:1`, 2]
        );
      }
    });
  });
});

test('parameters named like inherited properties', async () => {
  await withConnection(async (connection) => {
    for (const name of ['__proto__', 'toString']) {
      const reader = await connection.runAndReadAll(
        `select $${name}, $a`,
        ownProperties<DuckDBValue>([name, 1], ['a', 2]),
        { a: INTEGER }
      );
      assert.deepEqual(reader.getRows(), [[1, 2]]);
    }
  });
});
