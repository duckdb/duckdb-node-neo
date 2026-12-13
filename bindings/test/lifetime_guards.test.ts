import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, expect, suite, test } from 'vitest';

// Without the guards these scenarios can crash the process, so they run in a
// child process, which checks each error itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/lifetimeGuards.cjs', import.meta.url),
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

suite('lifetime guards', () => {
  test('a client context throws once its connection disconnects', async () => {
    await expectSurvives('connection_context_disconnected');
  }, testTimeoutMs);
  test('a file system throws once its database closes or its connection disconnects', async () => {
    await expectSurvives('file_system_closed_then_disconnected');
  }, testTimeoutMs);
  test('a callback client context throws once the connection running the query disconnects', async () => {
    await expectSurvives('callback_contexts_disconnected');
  }, testTimeoutMs);
  test('a copy callback client context throws once the connection running the query disconnects', async () => {
    await expectSurvives('copy_contexts_disconnected');
  }, testTimeoutMs);
  test('file handles opened through copy callback client contexts are closed with their database', async () => {
    await expectSurvives('copy_file_handles_closed');
  }, testTimeoutMs);
  test('a file system from a callback client context throws once its database closes', async () => {
    await expectSurvives('callback_file_system_closed');
  }, testTimeoutMs);
  test('file handles opened through callback client contexts are closed with their database', async () => {
    await expectSurvives('callback_file_handles_closed');
  }, testTimeoutMs);
  test('closing while a connect is in flight fails the connect', async () => {
    await expectSurvives('connect_during_close');
  }, testTimeoutMs);
});

// Here the callback's client context finds no connection, so a handle opened
// through it is not closed with its database. The open connection keeps the
// handle safe to use.
suite('callback client contexts without a connection', () => {
  let dir: string;
  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-lifetime-guards-'));
  });
  afterEach(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  function createOpeningFunction(
    file_path: string,
    handles: duckdb.FileHandle[],
  ): duckdb.TableFunction {
    const table_function = duckdb.create_table_function();
    duckdb.table_function_set_name(table_function, 'open_file');
    duckdb.table_function_set_bind(table_function, (info) => {
      const client_context = duckdb.table_function_get_client_context(info);
      const options = duckdb.create_file_open_options();
      duckdb.file_open_options_set_flag(options, duckdb.FileFlag.READ, true);
      handles.push(
        duckdb.file_system_open_sync(
          duckdb.client_context_get_file_system(client_context),
          file_path,
          options,
        ),
      );
      duckdb.bind_add_result_column(
        info,
        'a',
        duckdb.create_logical_type(duckdb.Type.VARCHAR),
      );
    });
    duckdb.table_function_set_init(table_function, () => {});
    duckdb.table_function_set_function(table_function, (_info, output) => {
      duckdb.data_chunk_set_size(output, 0);
    });
    return table_function;
  }

  function expectReadable(handle: duckdb.FileHandle) {
    const buffer = new Uint8Array(8);
    expect(duckdb.file_handle_read_sync(handle, buffer)).toBe(8);
    expect(new TextDecoder().decode(buffer)).toBe('contents');
    duckdb.file_handle_close_sync(handle);
  }

  test('a function registered through two databases', async () => {
    const file_path = path.join(dir, 'two_databases.txt');
    fs.writeFileSync(file_path, 'contents');
    const handles: duckdb.FileHandle[] = [];
    const table_function = createOpeningFunction(file_path, handles);
    const db1 = await duckdb.open();
    const db2 = await duckdb.open();
    const connection1 = await duckdb.connect(db1);
    const connection2 = await duckdb.connect(db2);
    try {
      duckdb.register_table_function(connection1, table_function);
      duckdb.register_table_function(connection2, table_function);
      duckdb.destroy_table_function_sync(table_function);
      await duckdb.query(connection2, 'select * from open_file()');
      expect(handles).toHaveLength(1);
      // The connection keeps the instance alive.
      duckdb.close_sync(db2);
      expectReadable(handles[0]);
    } finally {
      duckdb.disconnect_sync(connection1);
      duckdb.disconnect_sync(connection2);
      duckdb.close_sync(db1);
      duckdb.close_sync(db2);
    }
  });

  test('a query through another database handle for the same instance', async () => {
    const file_path = path.join(dir, 'instance_cache.txt');
    fs.writeFileSync(file_path, 'contents');
    const handles: duckdb.FileHandle[] = [];
    const table_function = createOpeningFunction(file_path, handles);
    const cache = duckdb.create_instance_cache();
    const db_path = path.join(dir, 'cached.db');
    const db1 = await duckdb.get_or_create_from_cache(cache, db_path);
    const db2 = await duckdb.get_or_create_from_cache(cache, db_path);
    const connection1 = await duckdb.connect(db1);
    const connection2 = await duckdb.connect(db2);
    try {
      duckdb.register_table_function(connection1, table_function);
      duckdb.destroy_table_function_sync(table_function);
      await duckdb.query(connection2, 'select * from open_file()');
      expect(handles).toHaveLength(1);
      duckdb.close_sync(db2);
      expectReadable(handles[0]);
    } finally {
      duckdb.disconnect_sync(connection1);
      duckdb.disconnect_sync(connection2);
      duckdb.close_sync(db1);
      duckdb.close_sync(db2);
    }
  });
});

suite('closing while a connect is in flight', () => {
  test('still closes the database once the connect is done', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-lifetime-guards-'));
    try {
      // The cache reuses an instance until all its handles close, and connection
      // ids count up within an instance, so a repeated id shows it was closed.
      const cache = duckdb.create_instance_cache();
      const db_path = path.join(dir, 'deferred.db');
      const connectionId = async (db: duckdb.Database) => {
        const connection = await duckdb.connect(db);
        const id = duckdb.client_context_get_connection_id(
          duckdb.connection_get_client_context(connection),
        );
        duckdb.disconnect_sync(connection);
        return id;
      };

      const db = await duckdb.get_or_create_from_cache(cache, db_path);
      const first_id = await connectionId(db);
      const connecting = duckdb.connect(db);
      duckdb.close_sync(db);
      await expect(connecting).rejects.toThrow('Failed to connect: instance closed');

      const reopened = await duckdb.get_or_create_from_cache(cache, db_path);
      try {
        expect(await connectionId(reopened)).toBe(first_id);
      } finally {
        duckdb.close_sync(reopened);
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
