import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// A process must exit, with the right code, while queries that call JS functions
// are running. A failure hangs, so each scenario runs in a child process.

const fixturePath = fileURLToPath(
  new URL('./fixtures/processExit.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes about a second at most. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 20000;
const testTimeoutMs = 30000;

interface FixtureResult {
  stdout: string;
  stderr: string;
  code: number | null;
  signal: NodeJS.Signals | null;
}

function runFixture(...args: (string | number)[]): Promise<FixtureResult> {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      [fixturePath, ...args.map(String)],
      {
        cwd: bindingsRoot,
        timeout: exitTimeoutMs,
        // Node's default, which several_queries relies on.
        env: { ...process.env, UV_THREADPOOL_SIZE: '4' },
      },
      (_error, stdout, stderr) => {
        resolve({
          stdout: stdout.trim(),
          stderr,
          code: child.exitCode,
          signal: child.signalCode,
        });
      },
    );
  });
}

// What a fixture that exits in this way should give.
function expectedResult(how: string, stdout: unknown = ''): object {
  const isUncaught = how === 'uncaught' || how === 'rejection';
  return {
    stdout,
    stderr: isUncaught ? expect.stringContaining('Error: uncaught') : '',
    code: isUncaught ? 1 : 7,
    signal: null,
  };
}

async function countRows(file: string): Promise<bigint> {
  const db = await duckdb.open(file);
  const connection = await duckdb.connect(db);
  try {
    const result = await duckdb.query(connection, 'select count(*) from t');
    const chunk = await duckdb.fetch_chunk(result);
    const data = duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk!, 0), 8);
    return new DataView(data.buffer, data.byteOffset, 8).getBigInt64(0, true);
  } finally {
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
  }
}

const ways = ['call', 'timer', 'uncaught', 'rejection', 'to_string'];

suite('process exit', () => {
  for (const family of ['scalar', 'table', 'copy']) {
    for (const how of ways) {
      test.for([1, 4])(
        `during a query with a ${family} function, by ${how}, threads = %i`,
        { timeout: testTimeoutMs },
        async (threads) => {
          expect(await runFixture('during_query', family, how, threads)).toEqual(
            expectedResult(how),
          );
        },
      );
    }
  }
  for (const how of ['call', 'timer', 'uncaught']) {
    test.for([1, 4])(
      `during a query that turns errors into NULL, by ${how}, threads = %i`,
      { timeout: testTimeoutMs },
      async (threads) => {
        expect(await runFixture('during_try', how, threads)).toEqual(expectedResult(how));
      },
    );
  }
  for (const scenario of ['try_write', 'worker_try_write']) {
    test.for([
      ['query', 'range'],
      ['query', '1'],
      ['prepared', 'range'],
      ['prepared_streaming', 'range'],
      ['pending', 'range'],
      ['pending_rebound', 'range'],
      ['prepared_disconnected', 'range'],
      ['pending_disconnected', 'range'],
    ] as const)(
      `${scenario} leaves no partial write, by %s, argument = %s`,
      { timeout: testTimeoutMs },
      async ([runner, argument]) => {
        const dir = mkdtempSync(path.join(tmpdir(), 'duckdb-process-exit-'));
        const file = path.join(dir, 'try.db');
        try {
          expect(await runFixture(scenario, runner, argument, file)).toEqual(
            expectedResult('call'),
          );
          expect(await countRows(file)).toBe(0n);
        } finally {
          rmSync(dir, { recursive: true });
        }
      },
    );
  }
  test.for([
    ['scalar', 'bind'],
    ['scalar', 'init'],
    ['scalar', 'main'],
    ['table', 'bind'],
    ['table', 'init'],
    ['table', 'local_init'],
    ['table', 'main'],
    ['copy', 'bind'],
    ['copy', 'global_init'],
    ['copy', 'main'],
    ['copy', 'finalize'],
  ] as const)('in a %s function %s', { timeout: testTimeoutMs }, async ([family, stage]) => {
    expect(await runFixture('in_callback', family, stage)).toEqual(expectedResult('call'));
  });
  test('at different points of a call', { timeout: testTimeoutMs }, async () => {
    const delaysUs = [0, 25, 50, 75, 100, 125, 150, 200];
    const results = await Promise.all(delaysUs.map((us) => runFixture('spin', us)));
    expect(results).toEqual(delaysUs.map(() => expectedResult('call')));
  });
  test.for(['call', 'timer', 'uncaught'])(
    'with several queries running and queued, by %s',
    { timeout: testTimeoutMs },
    async (how) => {
      const result = await runFixture('several_queries', how);
      try {
        expect(result).toEqual(expectedResult(how, expect.any(String)));
        expect(readFileSync(path.join(result.stdout, 'queued'), 'utf8').trim()).toBe('42');
      } finally {
        if (existsSync(result.stdout)) {
          rmSync(result.stdout, { recursive: true });
        }
      }
    },
  );
  test.for(['call', 'timer', 'end'])(
    'while only DuckDB threads call the function, by %s',
    { timeout: testTimeoutMs },
    async (how) => {
      expect(await runFixture('background', how)).toEqual(expectedResult(how));
    },
  );
  test.for([
    ['listener_calls_directly', 'closed', 'lets a listener call JS functions on the JS thread'],
    ['listener_waits', 'failed', 'fails work in a listener that needs a call from another thread'],
    ['listener_uses_arguments', 'threw', 'ends the arguments of the running call'],
    ['listener_throws', 'failed', 'fails the query even if a listener stops the exit'],
    ['listener_count', '', 'adds one listener and prints no warning'],
    ['listener_removed', '', 'adds the listener again if it was removed'],
    ['listener_process_replaced', '', 'works if the global process is replaced'],
    ['listener_destroys_function', '', 'adds the listener before it uses the function'],
  ] as const)('$2', { timeout: testTimeoutMs }, async ([scenario, stdout]) => {
    expect(await runFixture(scenario)).toEqual(expectedResult('call', stdout));
  });
  for (const how of ['call', 'timer', 'uncaught', 'to_string']) {
    test.for([1, 4])(
      `of a Worker, by ${how}, threads = %i`,
      { timeout: testTimeoutMs },
      async (threads) => {
        expect(await runFixture('worker', how, threads)).toEqual(expectedResult('call'));
      },
    );
  }
  test('while a Worker also runs such a query', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('with_worker')).toEqual(expectedResult('call'));
  });
});
