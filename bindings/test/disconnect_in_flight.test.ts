import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Without deferring the disconnect or the destroy these scenarios can crash
// the process, so they run in a child process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/disconnectInFlight.cjs', import.meta.url),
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
      [fixturePath, scenario],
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

suite('disconnect while in flight', () => {
  test('query and prepare complete when disconnected in flight', async () => {
    await expectSurvives('query_and_prepare');
  }, testTimeoutMs);
  test('extract statements completes when disconnected in flight', async () => {
    await expectSurvives('extract_statements');
  }, testTimeoutMs);
  test('prepare extracted statement completes when disconnected in flight', async () => {
    await expectSurvives('prepare_extracted_statement');
  }, testTimeoutMs);
  test('execute prepared and execute pending complete when disconnected in flight', async () => {
    await expectSurvives('execute_prepared_and_pending');
  }, testTimeoutMs);
  test('closing the database during a deferred disconnect lets the query complete', async () => {
    await expectSurvives('close_during_deferred_disconnect');
  }, testTimeoutMs);
  test('callback client contexts throw during a deferred disconnect', async () => {
    await expectSurvives('callback_context_during_deferred_disconnect');
  }, testTimeoutMs);
  test('execute prepared completes when its statement is destroyed in flight', async () => {
    await expectSurvives('execute_prepared_destroyed');
  }, testTimeoutMs);
});
