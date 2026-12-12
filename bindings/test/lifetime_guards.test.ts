import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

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
  test('closing while a connect is in flight fails the connect', async () => {
    await expectSurvives('connect_during_close');
  }, testTimeoutMs);
});
