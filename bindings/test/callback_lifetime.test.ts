import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Without the guards these scenarios read freed memory, which can crash the
// process, so they run in a child process, which checks each error itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/callbackLifetime.cjs', import.meta.url),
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

suite('callback lifetime', () => {
  test('scalar function bind, init and function info throw after their callback', async () => {
    await expectSurvives('scalar_infos');
  }, testTimeoutMs);
  test('table function bind, init, local init and function info throw after their callback', async () => {
    await expectSurvives('table_infos');
  }, testTimeoutMs);
  test('copy function bind, global init, sink and finalize info throw after their callback', async () => {
    await expectSurvives('copy_infos');
  }, testTimeoutMs);
  test('a scalar function input chunk, its vectors and the output vector throw after the callback', async () => {
    await expectSurvives('scalar_chunk');
  }, testTimeoutMs);
  test('a table function output chunk and its vectors, including child vectors, throw after the callback', async () => {
    await expectSurvives('table_chunk');
  }, testTimeoutMs);
  test('a copy function sink chunk and its vectors throw after the callback', async () => {
    await expectSurvives('copy_sink_chunk');
  }, testTimeoutMs);
  test('chunks and vectors created during a callback keep working after it', async () => {
    await expectSurvives('created_in_callback');
  }, testTimeoutMs);
  test('info throws after a callback that threw', async () => {
    await expectSurvives('thrown_callback_infos');
  }, testTimeoutMs);
});
