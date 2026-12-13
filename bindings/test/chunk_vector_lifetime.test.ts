import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Without the chunk kept alive these scenarios crash the process, so they run
// in a child process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/chunkVectorLifetime.cjs', import.meta.url),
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

suite('chunk vector lifetime', { timeout: testTimeoutMs }, () => {
  test('a vector from create_data_chunk used after the chunk is collected', async () => {
    await expectSurvives('created_chunk_vector');
  });
  test('a vector from fetch_chunk used after the chunk is collected', async () => {
    await expectSurvives('fetched_chunk_vector');
  });
  test('a vector from result_get_chunk used after the chunk is collected', async () => {
    await expectSurvives('result_chunk_vector');
  });
  test('struct, array and list children used after the chunk and their parents are collected', async () => {
    await expectSurvives('chunk_vector_children');
  });
  test('children taken before data_chunk_reset', async () => {
    await expectSurvives('children_after_reset');
  });
});
