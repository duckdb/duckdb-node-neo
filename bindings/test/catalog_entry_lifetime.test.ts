import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

// Without the checks these scenarios read freed memory, so they run in a child
// process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/catalogEntryLifetime.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes well under a second. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 15000;
const testTimeoutMs = 30000;

interface FixtureResult {
  stdout: string;
  stderr: string;
  code: number | null;
  signal: NodeJS.Signals | null;
}

function runFixture(scenario: string): Promise<FixtureResult> {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      ['--expose-gc', fixturePath, scenario],
      { cwd: bindingsRoot, timeout: exitTimeoutMs },
      (_error, stdout, stderr) => {
        resolve({ stdout, stderr, code: child.exitCode, signal: child.signalCode });
      },
    );
  });
}

async function expectSurvives(scenario: string) {
  const result = await runFixture(scenario);
  expect(
    { code: result.code, signal: result.signal, stderr: result.stderr },
    `scenario "${scenario}"`,
  ).toEqual({ code: 0, signal: null, stderr: '' });
  expect(result.stdout.trim()).toBe('done');
}

async function withTable(
  fn: (connection: duckdb.Connection, db: duckdb.Database) => Promise<void>,
) {
  await withConnection(async (connection, db) => {
    await duckdb.query(connection, 'CREATE TABLE t(i INTEGER)');
    await fn(connection, db);
  });
}

function lookUpTable(catalog: duckdb.Catalog, context: duckdb.ClientContext) {
  const entry = duckdb.catalog_get_entry(catalog, context, duckdb.CatalogEntryType.TABLE, 'main', 't');
  expect(entry).not.toBeNull();
  return entry!;
}

// Looks up t through the connection's own client context, in a transaction.
async function lookUpTableThrough(connection: duckdb.Connection) {
  await duckdb.query(connection, 'BEGIN TRANSACTION');
  const context = duckdb.connection_get_client_context(connection);
  return lookUpTable(duckdb.client_context_get_catalog(context, 'memory')!, context);
}

function expectEntryReads(entry: duckdb.CatalogEntry) {
  expect(duckdb.catalog_entry_get_name(entry)).toBe('t');
  expect(duckdb.catalog_entry_get_type(entry)).toBe(duckdb.CatalogEntryType.TABLE);
}

function expectEntryThrows(entry: duckdb.CatalogEntry, message: string) {
  expect(() => duckdb.catalog_entry_get_name(entry)).toThrowError(message);
  expect(() => duckdb.catalog_entry_get_type(entry)).toThrowError(message);
}

suite('catalog entry lifetime', () => {
  suite('reads after the instance is gone', () => {
    test('throw once the connection disconnects and the instance closes, even after its memory is reused', async () => {
      await expectSurvives('closed_then_reused');
    }, testTimeoutMs);
    test('still read the entry when only the instance and connection handles are collected', async () => {
      await expectSurvives('instance_handles_collected');
    }, testTimeoutMs);
  });

  test('reads work while the instance and connection are open', async () => {
    await withTable(async (connection) => {
      expectEntryReads(await lookUpTableThrough(connection));
      await duckdb.query(connection, 'ROLLBACK');
    });
  });

  test('reads keep working after the instance closes while the connection is open', async () => {
    await withTable(async (connection, db) => {
      const entry = await lookUpTableThrough(connection);
      duckdb.close_sync(db);
      expectEntryReads(entry);
      duckdb.disconnect_sync(connection);
      expectEntryThrows(entry, 'Connection disconnected');
    });
  });

  test('reads throw once the connection disconnects', async () => {
    await withTable(async (connection) => {
      const entry = await lookUpTableThrough(connection);
      duckdb.disconnect_sync(connection);
      expectEntryThrows(entry, 'Connection disconnected');
    });
  });

  test("reads check the connection looked up through, not the catalog's", async () => {
    await withTable(async (connection, db) => {
      const other = await duckdb.connect(db);
      try {
        await duckdb.query(connection, 'BEGIN TRANSACTION');
        await duckdb.query(other, 'BEGIN TRANSACTION');
        const catalog = duckdb.client_context_get_catalog(
          duckdb.connection_get_client_context(connection),
          'memory',
        )!;
        const entry = lookUpTable(catalog, duckdb.connection_get_client_context(other));
        duckdb.disconnect_sync(connection);
        expectEntryReads(entry);
        duckdb.disconnect_sync(other);
        expectEntryThrows(entry, 'Connection disconnected');
      } finally {
        duckdb.disconnect_sync(other);
      }
    });
  });

  test('an entry from a callback client context throws once the connection running the query disconnects', async () => {
    await withTable(async (connection, db) => {
      const entries: duckdb.CatalogEntry[] = [];
      const scalarFunction = duckdb.create_scalar_function();
      duckdb.scalar_function_set_name(scalarFunction, 'lookup');
      duckdb.scalar_function_set_return_type(scalarFunction, duckdb.create_logical_type(duckdb.Type.BOOLEAN));
      duckdb.scalar_function_set_bind(scalarFunction, (info) => {
        const context = duckdb.scalar_function_get_client_context(info);
        const entry = lookUpTable(duckdb.client_context_get_catalog(context, 'memory')!, context);
        expectEntryReads(entry);
        entries.push(entry);
      });
      duckdb.scalar_function_set_function(scalarFunction, () => {});
      duckdb.register_scalar_function(connection, scalarFunction);
      duckdb.destroy_scalar_function_sync(scalarFunction);
      await duckdb.query(connection, 'SELECT lookup() WHERE false');
      expect(entries).toHaveLength(1);
      duckdb.disconnect_sync(connection);
      expectEntryThrows(entries[0], 'Connection disconnected');
      duckdb.close_sync(db);
      expectEntryThrows(entries[0], 'Connection disconnected');
    });
  });
});
