import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// What a query reports when a JS function throws. Values other than Errors are
// converted to strings, which can run JS that throws in turn. Mishandling that
// can hang the query, or leave an exception pending that takes down the process,
// so each callback is tested in a child process.

const fixturePath = fileURLToPath(
  new URL('./fixtures/thrownValues.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each child takes well under a second. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 20000;
const testTimeoutMs = 30000;

const fallback = 'JS function failed without an error message';

const expectedMessages = {
  error: 'boom',
  object_with_message: 'boom',
  string: 'boom',
  number: '42',
  undefined: 'undefined',
  null: 'null',
  object: '[object Object]',
  error_empty_message: 'Error',
  type_error_empty_message: 'TypeError',
  error_non_string_message: 'Error: 42',
  empty_string: fallback,
  // DuckDB reads messages up to the first NUL.
  string_leading_nul: fallback,
  error_leading_nul: 'TypeError: ',
  symbol: fallback,
  null_prototype: fallback,
  to_string_throws: fallback,
  to_string_throws_null: fallback,
  message_getter_throws: fallback,
  proxy_traps_throw: fallback,
};

interface FixtureResult {
  stdout: string;
  stderr: string;
  code: number | null;
  signal: NodeJS.Signals | null;
}

function runFixture(...args: string[]): Promise<FixtureResult> {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      [fixturePath, ...args],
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

suite('thrown values', () => {
  const invalidInput = 'Invalid Input Error: ';
  const binder = 'Binder Error: ';
  const tableFunctionLocation = '\n\nLINE 1: SELECT * FROM my_func()\n                      ^^^^^^^^^';
  test.for([
    ['scalar', 'bind', binder, ''],
    ['scalar', 'init', invalidInput, ''],
    ['scalar', 'main', invalidInput, ''],
    ['table', 'bind', binder, tableFunctionLocation],
    ['table', 'init', invalidInput, ''],
    ['table', 'local_init', invalidInput, ''],
    ['table', 'main', invalidInput, ''],
    ['copy', 'bind', binder, ''],
    ['copy', 'global_init', invalidInput, ''],
    ['copy', 'sink', invalidInput, ''],
    ['copy', 'finalize', invalidInput, ''],
  ] as const)(
    '%s function %s',
    { timeout: testTimeoutMs },
    async ([family, stage, prefix, suffix]) => {
      const { stdout, ...exit } = await runFixture(family, stage);
      expect(exit).toEqual({ stderr: '', code: 0, signal: null });
      expect(JSON.parse(stdout)).toEqual(
        Object.fromEntries(
          Object.entries(expectedMessages).map(([name, message]) => [name, prefix + message + suffix]),
        ),
      );
    },
  );
  // The same messages when the callback is called on the JS thread.
  test.for([
    ['scalar', 'init'],
    ['scalar', 'main'],
    ['table', 'init'],
    ['table', 'local_init'],
    ['table', 'main'],
    ['copy', 'global_init'],
    ['copy', 'sink'],
    ['copy', 'finalize'],
  ] as const)(
    '%s function %s, called on the JS thread',
    { timeout: testTimeoutMs },
    async ([family, stage]) => {
      const { stdout, ...exit } = await runFixture(family, stage, 'direct');
      expect(exit).toEqual({ stderr: '', code: 0, signal: null });
      expect(JSON.parse(stdout)).toEqual(
        Object.fromEntries(
          Object.entries(expectedMessages).map(([name, message]) => [name, invalidInput + message]),
        ),
      );
    },
  );
});
