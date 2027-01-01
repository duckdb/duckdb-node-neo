import { assert, describe, expect, test } from 'vitest';
import { DuckDBPendingResult, DuckDBValue } from '../src';
import { withConnection } from './util/testHelpers';

describe('SQL with several statements', () => {
  const create = 'create or replace table t(i integer)';
  const cases: [sql: string, firstQuery: DuckDBValue[][], last: DuckDBValue[][]][] = [
    ['select 1; select 2', [[1]], [[2]]],
    ['select 1 where false; select 2', [], [[2]]],
    [`select 1; ${create}`, [[1]], []],
    [`${create}; select 1; select 2`, [[1]], [[2]]],
    [`${create}; insert into t values (1), (2)`, [[2n]], [[2n]]],
    [
      `${create}; insert into t values (1) returning i; select 2`,
      [[1]],
      [[2]],
    ],
  ];
  for (const [sql, firstQuery, last] of cases) {
    test(sql, async () => {
      await withConnection(async (connection) => {
        const result = await connection.run(sql);
        assert.deepEqual(await result.getRows(), firstQuery);
        for (const method of ['run', 'stream', 'start', 'startStream'] as const) {
          const returned = await connection[method](sql, []);
          const lastResult =
            returned instanceof DuckDBPendingResult
              ? await returned.getResult()
              : returned;
          assert.deepEqual(await lastResult.getRows(), last);
        }
      });
    });
  }
});

describe('extracted statements can be prepared once', () => {
  test('after preparing', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('select 1; select 2');
      await extracted.prepare(1);
      await expect(extracted.prepare(1)).rejects.toThrow(
        /^statement 1 has already been prepared$/
      );
      const reader = await (await extracted.prepare(0)).runAndReadAll();
      assert.deepEqual(reader.getRows(), [[1]]);
    });
  });
  test('while preparing', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('select 1');
      const first = extracted.prepare(0);
      await expect(extracted.prepare(0)).rejects.toThrow(
        /^statement 0 has already been prepared$/
      );
      const reader = await (await first).runAndReadAll();
      assert.deepEqual(reader.getRows(), [[1]]);
    });
  });
  test('after preparing fails', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('from later');
      await expect(extracted.prepare(0)).rejects.toThrow(/^Catalog Error/);
      await connection.run('create table later(i integer)');
      await expect(extracted.prepare(0)).rejects.toThrow(
        /^statement 0 has already been prepared$/
      );
    });
  });
  test('an invalid index does not count', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('select 1');
      for (let i = 0; i < 2; i++) {
        await expect(extracted.prepare(-1)).rejects.toThrow(/index/);
      }
      await extracted.prepare(0);
    });
  });
});

test('binding a name the statement does not have', async () => {
  await withConnection(async (connection) => {
    await expect(connection.run('select $a', { nope: 1 })).rejects.toThrow(
      /^Failed to retrieve bind parameter index: no parameter named "nope"$/
    );
  });
});
