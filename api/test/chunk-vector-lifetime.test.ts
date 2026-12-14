import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Without the chunk kept alive or the strings zeroed, these scenarios crash the
// process or read freed memory, so they run in a child process, which checks
// each result itself. The fixture loads the built package.

const fixturePath = fileURLToPath(
  new URL('./fixtures/chunkVectorLifetime.cjs', import.meta.url),
);
const apiRoot = fileURLToPath(new URL('..', import.meta.url));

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
      { cwd: apiRoot, timeout: exitTimeoutMs },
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
  test('flushing a created chunk column after the chunk is collected', async () => {
    await expectSurvives('flush_created_chunk_column');
  });
  test('flushing a struct column after the chunk is collected', async () => {
    await expectSurvives('flush_created_chunk_struct_column');
  });
  test('reading a fetched chunk column after the chunk is collected', async () => {
    await expectSurvives('read_fetched_chunk_column');
  });
  test('reading string columns of a new chunk before writing them', async () => {
    await expectSurvives('read_unwritten_columns');
  });
  test('reading long strings from columns got before DuckDBDataChunk.reset()', async () => {
    await expectSurvives('read_held_columns_after_reset');
  });
});
