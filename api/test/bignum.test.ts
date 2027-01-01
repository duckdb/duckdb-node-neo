import { assert, describe, test } from 'vitest';
import { BIGNUM } from '../src';
import { withConnection } from './util/testHelpers';

// DuckDB compares BIGNUMs by their bytes, so a value written from JS has to be
// stored the same way as one made in SQL.
describe('BIGNUM parameters and appended values', () => {
  const values = [0n, 1n, -1n, -300n, 2n ** 64n, -(2n ** 200n)];

  test('a bound value equals the same value in SQL', async () => {
    await withConnection(async (connection) => {
      for (const value of values) {
        const reader = await connection.runAndReadAll(
          `select $1 as v, $1 = '${value}'::bignum, $1 < '${value + 1n}'::bignum`,
          [value],
          [BIGNUM]
        );
        assert.deepEqual(reader.getRows(), [[value, true, true]]);
      }
    });
  });

  test('an appended value equals the same value in SQL', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table t (v bignum)');
      const appender = await connection.createAppender('t');
      for (const value of values) {
        appender.appendBigNum(value);
        appender.endRow();
      }
      appender.closeSync();
      const reader = await connection.runAndReadAll(
        'select v, v = v::varchar::bignum from t'
      );
      assert.deepEqual(
        reader.getRows(),
        values.map((value) => [value, true])
      );
    });
  });
});
