import { assert, beforeAll, describe, test } from 'vitest';
import {
  DuckDBInstance,
  DuckDBIntegerVector,
  INTEGER,
  StatementType,
} from '../src';
import {
  assertColumns,
  assertValues,
  setDefaultTimezone,
  withConnection,
} from './util/testHelpers';

describe('connection', () => {
  beforeAll(setDefaultTimezone);

  test('should support creating, connecting, running a basic query, and reading results', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const result = await connection.run('select 42 as num');
    assertColumns(result, [{ name: 'num', type: INTEGER }]);
    const chunk = await result.fetchChunk();
    assert.isDefined(chunk);
    if (chunk) {
      assert.strictEqual(chunk.columnCount, 1);
      assert.strictEqual(chunk.rowCount, 1);
      assertValues<number, DuckDBIntegerVector>(
        chunk,
        0,
        DuckDBIntegerVector,
        [42],
      );
    }
    instance.closeSync();
  });
  test('disconnecting connections', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const prepared1 = await connection.prepare('select 1');
    assert.isDefined(prepared1);
    prepared1.destroySync();
    connection.disconnectSync();
    try {
      await connection.prepare('select 2');
      assert.fail('should throw');
    } catch (err) {
      assert.deepEqual(
        err,
        new Error('Failed to prepare: connection disconnected'),
      );
    }
    // ensure double-disconnect doesn't break anything
    connection.disconnectSync();
  });
  test('disconnecting while work is in flight lets it finish', async () => {
    const instance = await DuckDBInstance.create();
    try {
      // Repeated, because each attempt races the thread pool.
      for (let i = 0; i < 20; i++) {
        const connection = await instance.connect();
        const prepared = await connection.prepare('select $1::int as num');
        prepared.bindInteger(1, 7);
        // disconnectSync destroys the tracked statement while it runs.
        const running = prepared.run();
        const querying = connection.run('select 42 as num');
        connection.disconnectSync();
        const result = await running;
        // Read from the statement before the destroy, not after.
        assert.strictEqual(result.statementType, StatementType.SELECT);
        assert.deepEqual(await result.getRows(), [[7]]);
        assert.deepEqual(await (await querying).getRows(), [[42]]);
      }
    } finally {
      instance.closeSync();
    }
  });
  test('client context', async () => {
    await withConnection(async (connection) => {
      const clientContext = connection.clientContext;
      assert.isDefined(clientContext);
      assert.isDefined(clientContext.connectionId);
      assert.strictEqual(clientContext.connection, connection);
    });
  });
  test('client context is the same object on every access', async () => {
    await withConnection(async (connection) => {
      const clientContext = connection.clientContext;
      assert.strictEqual(connection.clientContext, clientContext);
      assert.strictEqual(connection.getClientContext(), clientContext);
    });
  });
  test('client context throws after disconnect, even once cached', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const connection = await instance.connect();
      connection.getClientContext();
      connection.disconnectSync();
      assert.throws(
        () => connection.getClientContext(),
        'Connection disconnected',
      );
    } finally {
      instance.closeSync();
    }
  });
  test('connections have distinct client contexts', async () => {
    const instance = await DuckDBInstance.create();
    try {
      using connection1 = await instance.connect();
      using connection2 = await instance.connect();
      assert.notStrictEqual(
        connection1.clientContext,
        connection2.clientContext,
      );
    } finally {
      instance.closeSync();
    }
  });
});
