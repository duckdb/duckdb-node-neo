import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// A file handle keeps its file system, client context, connection and database
// alive, so that it can be used, and is finalized, before any of them, and
// closing its database closes it. Without that, using the handle after its
// parents are collected, or disconnected and closed, crashes the process,
// which has no in-process assertion, so these run the scenarios in a child
// process and check it survives.

const fixturePath = fileURLToPath(
  new URL('./fixtures/fileHandleParents.cjs', import.meta.url),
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

suite('file handle parents', () => {
  test('a handle can be used after its parents are collected', async () => {
    await expectSurvives('parents_collected');
  }, testTimeoutMs);
  test('a handle can be used after its connection is disconnected', async () => {
    await expectSurvives('connection_disconnected');
  }, testTimeoutMs);
  test('a handle is closed with its database', async () => {
    await expectSurvives('database_closed');
  }, testTimeoutMs);
  test('a handle is closed with its database after a disconnect', async () => {
    await expectSurvives('connection_disconnected_and_database_closed');
  }, testTimeoutMs);
  test('a handle and its parents can be collected together', async () => {
    await expectSurvives('all_collected');
  }, testTimeoutMs);
  test('a worker can exit with a handle and its parents left open', async () => {
    await expectSurvives('left_open_in_worker');
  }, testTimeoutMs);
});
