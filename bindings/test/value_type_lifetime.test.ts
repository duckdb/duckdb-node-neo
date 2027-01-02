import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// If a type still points into its value these scenarios crash the process, so
// they run in a child process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/valueTypeLifetime.cjs', import.meta.url),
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

suite('value type lifetime', { timeout: testTimeoutMs }, () => {
  test('reading a type after its value is collected', async () => {
    await expectSurvives('type_id');
  });
  test('making a vector from a type after its value is collected', async () => {
    await expectSurvives('create_vector');
  });
  test("a nested type's children after the value and their parents are collected", async () => {
    await expectSurvives('nested_child');
  });
});
