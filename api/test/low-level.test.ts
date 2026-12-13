import duckdb from '@duckdb/node-bindings';
import { assert, describe, test } from 'vitest';
import {
  DuckDBExtractedStatements,
  DuckDBInstance,
  DuckDBMaterializedResult,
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

  test('prepared statement', async () => {
    using instance = await DuckDBInstance.create();
    using connection = await instance.connect();
    const prepared = await connection.prepare('select $1::int, $2::int');
    assert.strictEqual(duckdb.nparams(prepared.prepared_statement), 2);
  });
});
