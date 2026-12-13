import duckdb from '@duckdb/node-bindings';
import { readFileSync } from 'node:fs';
import { assert, expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

const destroyed = /^Prepared statement destroyed$/;

// Every binding that takes a prepared statement, except destroy_prepare_sync
// and the two that return a promise, which are checked separately.
function syncBindings(prepared: duckdb.PreparedStatement): Record<string, () => unknown> {
  return {
    nparams: () => duckdb.nparams(prepared),
    parameter_name: () => duckdb.parameter_name(prepared, 1),
    param_type: () => duckdb.param_type(prepared, 1),
    param_logical_type: () => duckdb.param_logical_type(prepared, 1),
    prepared_statement_type: () => duckdb.prepared_statement_type(prepared),
    prepared_statement_column_count: () => duckdb.prepared_statement_column_count(prepared),
    prepared_statement_column_name: () => duckdb.prepared_statement_column_name(prepared, 0),
    prepared_statement_column_logical_type: () =>
      duckdb.prepared_statement_column_logical_type(prepared, 0),
    prepared_statement_column_type: () => duckdb.prepared_statement_column_type(prepared, 0),
    bind_parameter_index: () => duckdb.bind_parameter_index(prepared, 'x'),
    clear_bindings: () => duckdb.clear_bindings(prepared),
    bind_value: () => duckdb.bind_value(prepared, 1, duckdb.create_int32(2)),
    bind_boolean: () => duckdb.bind_boolean(prepared, 1, true),
    bind_int8: () => duckdb.bind_int8(prepared, 1, 2),
    bind_int16: () => duckdb.bind_int16(prepared, 1, 2),
    bind_int32: () => duckdb.bind_int32(prepared, 1, 2),
    bind_int64: () => duckdb.bind_int64(prepared, 1, 2n),
    bind_hugeint: () => duckdb.bind_hugeint(prepared, 1, 2n),
    bind_uhugeint: () => duckdb.bind_uhugeint(prepared, 1, 2n),
    bind_decimal: () => duckdb.bind_decimal(prepared, 1, { width: 4, scale: 1, value: 20n }),
    bind_uint8: () => duckdb.bind_uint8(prepared, 1, 2),
    bind_uint16: () => duckdb.bind_uint16(prepared, 1, 2),
    bind_uint32: () => duckdb.bind_uint32(prepared, 1, 2),
    bind_uint64: () => duckdb.bind_uint64(prepared, 1, 2n),
    bind_float: () => duckdb.bind_float(prepared, 1, 2),
    bind_double: () => duckdb.bind_double(prepared, 1, 2),
    bind_date: () => duckdb.bind_date(prepared, 1, { days: 2 }),
    bind_time: () => duckdb.bind_time(prepared, 1, { micros: 2n }),
    bind_timestamp: () => duckdb.bind_timestamp(prepared, 1, { micros: 2n }),
    bind_timestamp_tz: () => duckdb.bind_timestamp_tz(prepared, 1, { micros: 2n }),
    bind_interval: () => duckdb.bind_interval(prepared, 1, { months: 0, days: 2, micros: 0n }),
    bind_varchar: () => duckdb.bind_varchar(prepared, 1, '2'),
    bind_blob: () => duckdb.bind_blob(prepared, 1, new Uint8Array([2])),
    bind_null: () => duckdb.bind_null(prepared, 1),
    pending_prepared: () => duckdb.pending_prepared(prepared),
    pending_prepared_streaming: () => duckdb.pending_prepared_streaming(prepared),
  };
}

// Like the other async bindings given a destroyed handle (execute_pending,
// fetch_chunk), the execute bindings throw before returning a promise.
function asyncBindings(prepared: duckdb.PreparedStatement): Record<string, () => unknown> {
  return {
    execute_prepared: () => duckdb.execute_prepared(prepared),
    execute_prepared_streaming: () => duckdb.execute_prepared_streaming(prepared),
  };
}

// The functions duckdb.d.ts declares with a prepared statement parameter.
function declaredBindings(): string[] {
  const dts = readFileSync(
    new URL('../pkgs/@duckdb/node-bindings/duckdb.d.ts', import.meta.url),
    'utf8',
  );
  const pattern = /^export function (\w+)\(prepared_statement: PreparedStatement\b/gm;
  return [...dts.matchAll(pattern)].map((match) => match[1]);
}

function expectAllThrowDestroyed(prepared: duckdb.PreparedStatement) {
  const bindings = { ...syncBindings(prepared), ...asyncBindings(prepared) };
  for (const [name, call] of Object.entries(bindings)) {
    assert.throws(call, destroyed, undefined, name);
  }
}

async function readInt32(result: duckdb.Result): Promise<number> {
  const chunk = await duckdb.fetch_chunk(result);
  if (!chunk) {
    throw new Error('expected a chunk');
  }
  const data = duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk, 0), 4);
  duckdb.destroy_result_sync(result);
  return new Int32Array(data.buffer, data.byteOffset, 1)[0];
}

suite('prepared statement destroyed', () => {
  test('the lists cover every binding that takes a prepared statement', () => {
    const covered = Object.keys({ ...syncBindings(null!), ...asyncBindings(null!) });
    expect([...covered, 'destroy_prepare_sync'].sort()).toEqual(declaredBindings().sort());
  });
  test('every binding works before the destroy', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select $x::int as a');
      for (const [name, call] of Object.entries(syncBindings(prepared))) {
        // Leave no streaming pending result open on the connection.
        const value = call();
        if (name.startsWith('pending_prepared')) {
          duckdb.destroy_pending_sync(value as duckdb.PendingResult);
        }
      }
      duckdb.bind_int32(prepared, 1, 2);
      expect(await readInt32(await duckdb.execute_prepared(prepared))).toBe(2);
      expect(await readInt32(await duckdb.execute_prepared_streaming(prepared))).toBe(2);
    });
  });
  test('every binding throws after destroy_prepare_sync', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select $x::int as a');
      duckdb.destroy_prepare_sync(prepared);
      expectAllThrowDestroyed(prepared);
    });
  });
  test('destroying twice is a no-op', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select $x::int as a');
      duckdb.destroy_prepare_sync(prepared);
      duckdb.destroy_prepare_sync(prepared);
      expectAllThrowDestroyed(prepared);
    });
  });
  test('a destroy deferred by an in-flight execute reads as destroyed', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select $x::int as a');
      duckdb.bind_int32(prepared, 1, 1);
      const op = duckdb.execute_prepared(prepared);
      duckdb.destroy_prepare_sync(prepared);
      // Destroyed, not "Prepared statement is executing", for the binds too.
      expectAllThrowDestroyed(prepared);
      // The execute in flight still completes with its bound value.
      expect(await readInt32(await op)).toBe(1);
      expectAllThrowDestroyed(prepared);
      duckdb.destroy_prepare_sync(prepared);
    });
  });
  test('a destroy deferred by an in-flight streaming execute reads as destroyed', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select $x::int as a');
      duckdb.bind_int32(prepared, 1, 1);
      const op = duckdb.execute_prepared_streaming(prepared);
      duckdb.destroy_prepare_sync(prepared);
      // pending_prepared_streaming would open a second result on the
      // connection, but the destroyed check comes first.
      expectAllThrowDestroyed(prepared);
      expect(await readInt32(await op)).toBe(1);
    });
  });
});
