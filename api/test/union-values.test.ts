import { assert, describe, expect, test } from 'vitest';
import {
  ARRAY,
  DECIMAL,
  DuckDBConnection,
  DuckDBType,
  DuckDBUnionType,
  DuckDBValue,
  DuckDBVarCharType,
  ENUM,
  GEOMETRY,
  INTEGER,
  LIST,
  MAP,
  STRUCT,
  UNION,
  VARCHAR,
  VARIANT,
  decimalValue,
  geometryValue,
  listValue,
  structValue,
  unionValue,
  variantValue,
} from '../src';
import { withConnection } from './util/testHelpers';

const N_OR_S = UNION({ n: INTEGER, s: VARCHAR });
/** JSON is VARCHAR with an alias. */
const JSON_TYPE = new DuckDBVarCharType('JSON');
const POINT_1_2 = geometryValue(
  Buffer.from('0101000000000000000000f03f0000000000000040', 'hex')
);

/** Each writes one value of the given type to column `v` of a new table `t`. */
const writers: Record<
  string,
  (
    connection: DuckDBConnection,
    type: DuckDBType,
    value: DuckDBValue
  ) => Promise<void>
> = {
  append: async (connection, type, value) => {
    await connection.run(`create table t (v ${type})`);
    const appender = await connection.createAppender('t');
    appender.appendValue(value, type);
    appender.endRow();
    appender.closeSync();
  },
  bind: async (connection, type, value) => {
    await connection.run('create table t as select $1 as v', [value], [type]);
  },
};

/**
 * Asserts that the UNION at the SQL expression `union` in table `t` is not
 * itself NULL, has the given tag, and that all of its members are NULL.
 */
async function assertNullMember(
  connection: DuckDBConnection,
  type: DuckDBUnionType,
  union: string,
  tag: string
) {
  const members = type.memberTags
    .map((t) => `union_extract(${union}, '${t}') is null`)
    .join(', ');
  const reader = await connection.runAndReadAll(
    `select ${union} is null, union_tag(${union})::varchar, ${members} from t`
  );
  assert.deepEqual(reader.getRows(), [
    [false, tag, ...type.memberTags.map(() => true)],
  ]);
}

describe('UNION values', () => {
  for (const [name, write] of Object.entries(writers)) {
    describe(name, () => {
      const memberCases: [string, DuckDBUnionType, string][] = [
        ['first member', N_OR_S, 'n'],
        ['later member', N_OR_S, 's'],
        ['LIST member', UNION({ n: INTEGER, m: LIST(INTEGER) }), 'm'],
        [
          'STRUCT member',
          UNION({ n: INTEGER, m: STRUCT({ a: INTEGER, b: VARCHAR }) }),
          'm',
        ],
        ['MAP member', UNION({ n: INTEGER, m: MAP(VARCHAR, INTEGER) }), 'm'],
        ['ARRAY member', UNION({ n: INTEGER, m: ARRAY(INTEGER, 3) }), 'm'],
        ['UNION member', UNION({ n: INTEGER, m: N_OR_S }), 'm'],
        ['ENUM member', UNION({ n: INTEGER, m: ENUM(['a', 'b']) }), 'm'],
        ['DECIMAL member', UNION({ n: INTEGER, m: DECIMAL(10, 2) }), 'm'],
        ['GEOMETRY member', UNION({ n: INTEGER, m: GEOMETRY }), 'm'],
        ['VARIANT member', UNION({ n: INTEGER, m: VARIANT }), 'm'],
        ['JSON member', UNION({ n: INTEGER, m: JSON_TYPE }), 'm'],
      ];
      for (const [caseName, type, tag] of memberCases) {
        test(`NULL ${caseName}`, async () => {
          await withConnection(async (connection) => {
            await write(connection, type, unionValue(tag, null));
            await assertNullMember(connection, type, 'v', tag);
            const reader = await connection.runAndReadAll('from t');
            assert.deepEqual(reader.getRows(), [[unionValue(tag, null)]]);
          });
        });
      }

      // Members whose values are created with a type other than the member's.
      const castCases: [string, DuckDBType, DuckDBValue, string][] = [
        ['GEOMETRY', GEOMETRY, POINT_1_2, 'POINT (1 2)'],
        ['VARIANT', VARIANT, variantValue(42), '42'],
        ['VARIANT, unwrapped', VARIANT, 'duck', 'duck'],
        [
          'DECIMAL of another width',
          DECIMAL(10, 2),
          decimalValue(123n, 5, 2),
          '1.23',
        ],
        [
          'DECIMAL of a larger scale',
          DECIMAL(10, 2),
          decimalValue(1239n, 5, 3),
          '1.24',
        ],
      ];
      for (const [caseName, memberType, value, expected] of castCases) {
        test(`${caseName} member`, async () => {
          await withConnection(async (connection) => {
            const type = UNION({ n: INTEGER, m: memberType });
            await write(connection, type, unionValue('m', value));
            const reader = await connection.runAndReadAll(
              'select typeof(v), union_tag(v)::varchar, v.m::varchar from t'
            );
            assert.deepEqual(reader.getRows(), [
              [type.toString().replaceAll('"', ''), 'm', expected],
            ]);
          });
        });
      }

      test('JSON member', async () => {
        await withConnection(async (connection) => {
          const type = UNION({ n: INTEGER, j: JSON_TYPE });
          await write(connection, type, unionValue('j', '{"a":1}'));
          const reader = await connection.runAndReadAll(
            'select union_tag(v)::varchar, v.j::varchar from t'
          );
          assert.deepEqual(reader.getRows(), [['j', '{"a":1}']]);
        });
      });

      test('NULL member of a UNION in a LIST', async () => {
        await withConnection(async (connection) => {
          await write(
            connection,
            LIST(N_OR_S),
            listValue([
              unionValue('s', null),
              unionValue('n', 42),
              null,
              unionValue('n', null),
            ])
          );
          await assertNullMember(connection, N_OR_S, 'v[1]', 's');
          await assertNullMember(connection, N_OR_S, 'v[4]', 'n');
          const reader = await connection.runAndReadAll(
            'select v[2].n, v[3] is null from t'
          );
          assert.deepEqual(reader.getRows(), [[42, true]]);
        });
      });

      test('NULL member of a UNION in a STRUCT', async () => {
        await withConnection(async (connection) => {
          await write(
            connection,
            STRUCT({ u: N_OR_S, i: INTEGER }),
            structValue({ u: unionValue('s', null), i: 42 })
          );
          await assertNullMember(connection, N_OR_S, 'v.u', 's');
          const reader = await connection.runAndReadAll('select v.i from t');
          assert.deepEqual(reader.getRows(), [[42]]);
        });
      });

      test('NULL member of a UNION in a UNION', async () => {
        await withConnection(async (connection) => {
          await write(
            connection,
            UNION({ i: INTEGER, u: N_OR_S }),
            unionValue('u', unionValue('s', null))
          );
          await assertNullMember(connection, N_OR_S, 'v.u', 's');
        });
      });

      test('NULL UNION', async () => {
        await withConnection(async (connection) => {
          await write(connection, N_OR_S, null);
          const reader = await connection.runAndReadAll(
            'select v is null from t'
          );
          assert.deepEqual(reader.getRows(), [[true]]);
        });
      });

      const errorCases: [string, DuckDBType, DuckDBValue, string][] = [
        [
          'unknown tag',
          N_OR_S,
          unionValue('x', 42),
          'Tag "x" is not a member of UNION("n" INTEGER, "s" VARCHAR)',
        ],
        [
          'unknown tag with a NULL value',
          N_OR_S,
          unionValue('x', null),
          'Tag "x" is not a member of UNION("n" INTEGER, "s" VARCHAR)',
        ],
        [
          'member value that cannot be cast',
          UNION({ n: INTEGER, d: DECIMAL(4, 2) }),
          unionValue('d', decimalValue(99999n, 10, 0)),
          'Failed to cast the value of UNION member "d" to DECIMAL(4,2)',
        ],
        [
          'member value of the wrong JS type',
          N_OR_S,
          unionValue('n', 'duck'),
          'input is not a number',
        ],
      ];
      for (const [caseName, type, value, message] of errorCases) {
        test(caseName, async () => {
          await withConnection(async (connection) => {
            await expect(write(connection, type, value)).rejects.toThrowError(
              new Error(message)
            );
          });
        });
      }
    });
  }
});
