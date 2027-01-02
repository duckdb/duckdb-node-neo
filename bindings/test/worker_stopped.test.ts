import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Stopping a Worker that is using the bindings must not take down the process,
// or keep the Worker's database open. A failure aborts or hangs, so each
// scenario runs in a child process, which checks the rest itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/workerStopped.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes a few seconds at most. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 20000;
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
      [fixturePath, scenario],
      { cwd: bindingsRoot, timeout: exitTimeoutMs },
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

suite('worker stopped', () => {
  test.for([
    'open',
    'open_with_config',
    'get_or_create_from_cache',
    'get_or_create_from_cache_with_config',
    'connect',
    'query',
    'failing_query',
    'prepare',
    'extract_statements',
    'prepare_extracted_statement',
    'execute_prepared',
    'execute_prepared_streaming',
    'execute_pending',
    'fetch_chunk',
    'deferred_close',
  ])('during %s', { timeout: testTimeoutMs }, async (scenario) => {
    expect(await runFixture(scenario)).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('during queries with large results', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('result_memory')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('while loading the addon', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('load')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('during synchronous calls', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('sync_calls')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('during a query that calls a JS function', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('callback')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('while converting a value thrown by a JS function', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('thrown_value')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('during queries that a JS function fails', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('thrown_values')).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('by the main thread exiting during its query', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('main_exit')).toEqual({
      stdout: '',
      stderr: '',
      code: 7,
      signal: null,
    });
  });
});
