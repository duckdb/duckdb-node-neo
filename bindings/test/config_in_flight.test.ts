import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// If an open shares its config with other uses of it, these scenarios can crash
// the process, so they run in a child process, which checks each database itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/configInFlight.cjs', import.meta.url),
);
const bindingsRoot = fileURLToPath(new URL('..', import.meta.url));

// Each scenario takes a second or two. This must stay below the per-test
// timeout, so that execFile, not vitest, kills a hung child.
const exitTimeoutMs = 20000;
const testTimeoutMs = 30000;

interface FixtureResult {
  stdout: string;
  stderr: string;
  code: number | null;
  signal: NodeJS.Signals | null;
}

function runFixture(scenario: string, functionName: string): Promise<FixtureResult> {
  return new Promise((resolve) => {
    const child = execFile(
      process.execPath,
      ['--expose-gc', fixturePath, scenario, functionName],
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

suite.for(['open', 'get_or_create_from_cache'])(
  'config during %s',
  { timeout: testTimeoutMs },
  (functionName) => {
    test.for([
      ['used for several at once', 'share'],
      ['changed', 'set'],
      ['collected', 'collect'],
    ])('%s', async ([, scenario]) => {
      expect(await runFixture(scenario, functionName)).toEqual({
        stdout: 'done',
        stderr: '',
        code: 0,
        signal: null,
      });
    });
  },
);
