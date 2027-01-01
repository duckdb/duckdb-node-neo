import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Some bindings run DuckDB work on the JS thread. When that work calls a JS
// function, the call must not wait for the JS thread. A failure hangs or aborts,
// so each scenario runs in a child process, which checks the rest itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/jsThreadCallbacks.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes well under a second. This must stay below the per-test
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
      ['--expose-gc', fixturePath, scenario],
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

suite('JS functions called on the JS thread', () => {
  test.for([
    ['execute_task', 'by pending_execute_task'],
    ['execute_task_throws', 'by pending_execute_task, throwing'],
    ['appender_create', 'by appender_create_ext, for a column default'],
    ['appender_create_throws', 'by appender_create_ext, throwing'],
    ['appender_flush', 'by an appender flush, for a check constraint'],
    ['appender_flush_throws', 'by an appender flush, throwing'],
    ['rebind', 'by pending_prepared, which binds again'],
    ['rebind_throws', 'by pending_prepared, throwing'],
    ['arguments_after_call', 'leave arguments that throw after the call'],
    ['nested', 'can run other queries'],
    ['finalizer', 'are not called by a finalizer'],
    ['released', 'are released'],
    ['exit_unflushed', 'are not called when the process exits'],
    ['worker_unflushed', 'are not called when a Worker exits'],
    ['worker_exits_in_call', 'can exit their Worker'],
    ['worker_terminated_in_call', 'can have their Worker terminated'],
  ] as const)('$1', { timeout: testTimeoutMs }, async ([scenario]) => {
    expect(await runFixture(scenario)).toEqual({
      stdout: 'done',
      stderr: '',
      code: 0,
      signal: null,
    });
  });
  test('can exit the process', { timeout: testTimeoutMs }, async () => {
    expect(await runFixture('exit_in_call')).toEqual({
      stdout: '',
      stderr: '',
      code: 5,
      signal: null,
    });
  });
});
