import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

// Without the snapshot these scenarios read freed memory, so they run in a
// child process, which checks each result itself.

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

suite('catalog entry lifetime', () => {
  suite('reads return the snapshot after the entry is freed', () => {
    test('by DROP from another connection after commit', async () => {
      await expectSurvives('dropped');
    }, testTimeoutMs);
    test('by ALTER ... RENAME from another connection after commit', async () => {
      await expectSurvives('renamed');
    }, testTimeoutMs);
    test('by DETACH from another connection after commit', async () => {
      await expectSurvives('detached');
    }, testTimeoutMs);
    test('by disconnecting and closing the instance', async () => {
      await expectSurvives('closed_then_reused');
    }, testTimeoutMs);
    test('by collecting the instance and connection handles', async () => {
      await expectSurvives('instance_handles_collected');
    }, testTimeoutMs);
  });

  test('reads work while the instance and connection are open', async () => {
    await withTable(async (connection) => {
      expectEntryReads(await lookUpTableThrough(connection));
      await duckdb.query(connection, 'ROLLBACK');
    });
  });

  test('reads return the snapshot after the instance closes and the connection disconnects', async () => {
    await withTable(async (connection, db) => {
      const entry = await lookUpTableThrough(connection);
      duckdb.close_sync(db);
      expectEntryReads(entry);
      duckdb.disconnect_sync(connection);
      expectEntryReads(entry);
    });
  });

  test('reads return the snapshot after the connection disconnects', async () => {
    await withTable(async (connection) => {
      const entry = await lookUpTableThrough(connection);
      duckdb.disconnect_sync(connection);
      expectEntryReads(entry);
    });
  });

  test('an entry from a callback client context returns the snapshot after the query ends', async () => {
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
      expectEntryReads(entries[0]);
      duckdb.disconnect_sync(connection);
      expectEntryReads(entries[0]);
      duckdb.close_sync(db);
      expectEntryReads(entries[0]);
    });
  });
});
