import duckdb from '@duckdb/node-bindings';
import { expect, suite, test } from 'vitest';
import { expectResult } from './utils/expectResult';
import { BIGINT, INTEGER } from './utils/expectedLogicalTypes';
import { data } from './utils/expectedVectors';
import { sleep } from './utils/sleep';
import { withConnection } from './utils/withConnection';

// Every binding that uses a pending result, except destroy_pending_sync, throws
// before returning.
function expectAllThrow(pending: duckdb.PendingResult, message: string) {
  expect(() => duckdb.pending_execute_task(pending)).toThrow(message);
  expect(() => duckdb.pending_execute_check_state(pending)).toThrow(message);
  expect(() => duckdb.pending_error(pending)).toThrow(message);
  expect(() => duckdb.execute_pending(pending)).toThrow(message);
}

const alreadyExecuted = 'Pending result already executed';

suite('pending', () => {
  test('throws for a destroyed prepared statement', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select 11 as a');
      duckdb.destroy_prepare_sync(prepared);
      expect(() => duckdb.pending_prepared(prepared)).toThrow(
        'Prepared statement destroyed',
      );
      expect(() => duckdb.pending_prepared_streaming(prepared)).toThrow(
        'Prepared statement destroyed',
      );
    });
  });
  test('execute', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select 11 as a');
      const pending = duckdb.pending_prepared(prepared);
      const result = await duckdb.execute_pending(pending);
      await expectResult(result, {
        chunkCount: 1,
        rowCount: 1,
        columns: [
          { name: 'a', logicalType: INTEGER },
        ],
        chunks: [
          { rowCount: 1, vectors: [data(4, [true], [11])]},
        ],
      }, prepared);
    });
  });
  test('streaming', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select n::integer as int from range(5000) t(n)');
      const pending = duckdb.pending_prepared_streaming(prepared);
      const result = await duckdb.execute_pending(pending);
      await expectResult(result, {
        isStreaming: true,
        columns: [
          { name: 'int', logicalType: INTEGER },
        ],
        chunks: [
          { rowCount: 2048, vectors: [data(4, null, Array.from({ length: 2048 }).map((_, i) => i))]},
          { rowCount: 2048, vectors: [data(4, null, Array.from({ length: 2048 }).map((_, i) => 2048 + i))]},
          { rowCount: 904, vectors: [data(4, null, Array.from({ length: 904 }).map((_, i) => 4096 + i))]},
        ],
      }, prepared);
    });
  });
  test('tasks', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select count(*) as count from range(10_000)');
      const pending = duckdb.pending_prepared(prepared);
      let pending_state = duckdb.pending_execute_check_state(pending);
      while (!duckdb.pending_execution_is_finished(pending_state)) {
        pending_state = duckdb.pending_execute_task(pending);
        await sleep(0); // yield to allow progress
      }
      const result = await duckdb.execute_pending(pending);
      await expectResult(result, {
        chunkCount: 1,
        rowCount: 1,
        columns: [
          { name: 'count', logicalType: BIGINT },
        ],
        chunks: [
          { rowCount: 1, vectors: [data(8, [true], [10_000n])]},
        ],
      }, prepared);
    });
  });
  test.skip('interrupt', async () => { // interrupt does not appear to be entirely deterministic
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select count(*) as count from range(10_000)');
      const pending = duckdb.pending_prepared(prepared);
      duckdb.interrupt(connection);
      await sleep(0); // yield to allow progress

      let pending_state = duckdb.pending_execute_check_state(pending);
      while (!duckdb.pending_execution_is_finished(pending_state)) {
        pending_state = duckdb.pending_execute_task(pending);
        await sleep(0); // yield to allow progress
      }

      expect(pending_state).toBe(duckdb.PendingState.ERROR);
      expect(duckdb.pending_error(pending)).toBe('INTERRUPT Error: Interrupted!');
    });
  });
  for (const streaming of [false, true]) {
    test(`use during and after execute throws${streaming ? ' (streaming)' : ''}`, async () => {
      await withConnection(async (connection) => {
        const prepared = await duckdb.prepare(connection, 'select 11 as a');
        const pending = streaming
          ? duckdb.pending_prepared_streaming(prepared)
          : duckdb.pending_prepared(prepared);
        const resultPromise = duckdb.execute_pending(pending);
        expectAllThrow(pending, alreadyExecuted);
        const result = await resultPromise;
        expectAllThrow(pending, alreadyExecuted);
        // The first execute is unaffected.
        const chunk = await duckdb.fetch_chunk(result);
        expect(duckdb.data_chunk_get_size(chunk!)).toBe(1);
      });
    });
  }
  test('use after a failed execute throws', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, `select error('boom') from range(3)`);
      const pending = duckdb.pending_prepared(prepared);
      await expect(duckdb.execute_pending(pending)).rejects.toThrow('Invalid Input Error: boom');
      expectAllThrow(pending, alreadyExecuted);
    });
  });
  test('use after execute throws when a streaming query fails in fetch_chunk', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, `select error('boom') from range(3)`);
      const pending = duckdb.pending_prepared_streaming(prepared);
      const result = await duckdb.execute_pending(pending);
      await expect(duckdb.fetch_chunk(result)).rejects.toThrow('Invalid Input Error: boom');
      expectAllThrow(pending, alreadyExecuted);
    });
  });
  test('use after an interrupted execute throws', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(
        connection,
        'select count(*) from range(1_000_000_000) a(x), range(1_000) b(y) where x % 7 = y % 5',
      );
      const pending = duckdb.pending_prepared(prepared);
      const resultPromise = duckdb.execute_pending(pending);
      // Repeat, in case an interrupt before the worker starts is lost.
      const interval = setInterval(() => duckdb.interrupt(connection), 10);
      try {
        await expect(resultPromise).rejects.toThrow('INTERRUPT Error: Interrupted!');
      } finally {
        clearInterval(interval);
      }
      expectAllThrow(pending, alreadyExecuted);
    });
  });
  test('destroyed takes precedence over already executed', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select 11 as a');
      const pending = duckdb.pending_prepared(prepared);
      const resultPromise = duckdb.execute_pending(pending);
      expectAllThrow(pending, alreadyExecuted);
      duckdb.destroy_pending_sync(pending);
      expectAllThrow(pending, 'Pending result destroyed');
      await resultPromise;
      expectAllThrow(pending, 'Pending result destroyed');
    });
  });
  test('pending_error without an error is empty', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, 'select 11 as a');
      const pending = duckdb.pending_prepared(prepared);
      expect(duckdb.pending_error(pending)).toBe('');
      await duckdb.execute_pending(pending);
    });
  });
  test('a failed task leaves the error readable, then execute rejects with it', async () => {
    await withConnection(async (connection) => {
      const prepared = await duckdb.prepare(connection, `select error('boom') from range(3)`);
      const pending = duckdb.pending_prepared(prepared);
      const { ERROR, RESULT_READY } = duckdb.PendingState;
      let pending_state = duckdb.pending_execute_task(pending);
      while (pending_state !== ERROR && pending_state !== RESULT_READY) {
        await sleep(0); // yield to allow progress
        pending_state = duckdb.pending_execute_task(pending);
      }
      expect(pending_state).toBe(ERROR);
      expect(duckdb.pending_error(pending)).toBe('Invalid Input Error: boom');
      await expect(duckdb.execute_pending(pending)).rejects.toThrow('Invalid Input Error: boom');
      expectAllThrow(pending, alreadyExecuted);
    });
  });
  // TODO: query progress?
});
