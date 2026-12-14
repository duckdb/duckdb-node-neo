import duckdb from '@duckdb/node-bindings';
import { assert, describe, test } from 'vitest';
import {
  DuckDBDataChunk,
  DuckDBExtractedStatements,
  DuckDBInstance,
  DuckDBMaterializedResult,
  DuckDBPreparedStatement,
  VARCHAR,
} from '../src';

describe('low-level handles', () => {
  test('instance database', async () => {
    using instance = await DuckDBInstance.create();
    const connection = await duckdb.connect(instance.database);
    try {
      const result = await duckdb.query(connection, 'select 42 as answer');
      assert.deepEqual(
        await new DuckDBMaterializedResult(result).getRows(),
        [[42]]
      );
    } finally {
      duckdb.disconnect_sync(connection);
    }
  });

  test('connection', async () => {
    using instance = await DuckDBInstance.create();
    using connection = await instance.connect();
    const result = await duckdb.query(connection.connection, 'select 7');
    assert.deepEqual(
      await new DuckDBMaterializedResult(result).getRows(),
      [[7]]
    );
  });

  test('client context', async () => {
    using instance = await DuckDBInstance.create();
    using connection = await instance.connect();
    const clientContext = connection.clientContext;
    assert.strictEqual(
      duckdb.client_context_get_connection_id(clientContext.client_context),
      clientContext.connectionId
    );
  });

  test('extracted statements on an API connection', async () => {
    using instance = await DuckDBInstance.create();
    using connection = await instance.connect();
    const { extracted_statements, statement_count } =
      await duckdb.extract_statements(connection.connection, 'select 1; select 2');
    const extracted = new DuckDBExtractedStatements(
      connection,
      extracted_statements,
      statement_count
    );
    assert.strictEqual(extracted.connection, connection);
    const prepared = await extracted.prepare(1);
    assert.deepEqual(await (await prepared.run()).getRows(), [[2]]);
  });

  test('tracked prepared statements are destroyed on disconnect', async () => {
    using instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    const sql = 'select $1::int';
    const tracked = new DuckDBPreparedStatement(
      await duckdb.prepare(connection.connection, sql)
    );
    connection.trackPreparedStatement(tracked);
    const untracked = new DuckDBPreparedStatement(
      await duckdb.prepare(connection.connection, sql)
    );
    const { extracted_statements, statement_count } =
      await duckdb.extract_statements(connection.connection, sql);
    const extracted = await new DuckDBExtractedStatements(
      connection,
      extracted_statements,
      statement_count
    ).prepare(0);
    connection.disconnectSync();
    assert.throws(() => tracked.parameterCount, /Prepared statement destroyed/);
    assert.throws(
      () => extracted.parameterCount,
      /Prepared statement destroyed/
    );
    assert.strictEqual(untracked.parameterCount, 1);
  });

  test('tracking on a disconnected connection destroys and throws', async () => {
    using instance = await DuckDBInstance.create();
    using other = await instance.connect();
    const connection = await instance.connect();
    const prepared = new DuckDBPreparedStatement(
      await duckdb.prepare(other.connection, 'select $1::int')
    );
    connection.disconnectSync();
    assert.throws(
      () => connection.trackPreparedStatement(prepared),
      'Connection disconnected'
    );
    assert.throws(() => prepared.parameterCount, /Prepared statement destroyed/);
  });

  test('prepared statement', async () => {
    using instance = await DuckDBInstance.create();
    using connection = await instance.connect();
    const prepared = await connection.prepare('select $1::int, $2::int');
    assert.strictEqual(duckdb.nparams(prepared.prepared_statement), 2);
  });
  test('a long string nulled through another wrapper of the chunk reads as null', () => {
    const longString = 'a string longer than twelve bytes';
    const chunk = DuckDBDataChunk.create([VARCHAR], 1);
    chunk.setColumnValues(0, [longString]);
    const held = new DuckDBDataChunk(chunk.chunk).getColumnVector(0);
    new DuckDBDataChunk(chunk.chunk).setColumnValues(0, [null]);
    assert.isNull(held.getItem(0));
  });
});
