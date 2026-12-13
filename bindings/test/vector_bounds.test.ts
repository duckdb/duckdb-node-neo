import duckdb from '@duckdb/node-bindings';
import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { expect, suite, test } from 'vitest';

// Without the checks these scenarios crash the process, so they run in a child
// process, which checks each result itself.

const fixturePath = fileURLToPath(
  new URL('./fixtures/vectorBounds.cjs', import.meta.url),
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

const integerType = () => duckdb.create_logical_type(duckdb.Type.INTEGER);

function integerChunkVector() {
  const chunk = duckdb.create_data_chunk([integerType()]);
  return { chunk, vector: duckdb.data_chunk_get_vector(chunk, 0) };
}

function int32s(values: number[]): ArrayBuffer {
  return new Int32Array(values).buffer;
}

function readInt32s(vector: duckdb.Vector, count: number): number[] {
  const data = duckdb.vector_get_data(vector, count * 4);
  return Array.from(new Int32Array(data.buffer, data.byteOffset, count));
}

suite('vector bounds', { timeout: testTimeoutMs }, () => {
  suite('crashes become errors', () => {
    test('copying to a validity mask that is not writable', async () => {
      await expectSurvives('null_validity_write');
    });
    test("looking up an entry through another instance's client context after the catalog's instance closes", async () => {
      await expectSurvives('catalog_other_instance_closed');
    });
  });

  suite('source ranges', () => {
    const sourceMessage = 'Source data range out of bounds';
    test('copy_data_to_vector refuses a range past the source', () => {
      const { vector } = integerChunkVector();
      // This used to copy JS heap memory into the vector.
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 0, 8192),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 4, 8),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), 9, 0),
      ).toThrowError(sourceMessage);
    });
    test('copy_data_to_vector_validity refuses a range past the source', () => {
      const { vector } = integerChunkVector();
      duckdb.vector_ensure_validity_writable(vector);
      expect(() =>
        duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(8), 0, 16),
      ).toThrowError(sourceMessage);
    });
    test('the offset and count do not overflow', () => {
      const { vector } = integerChunkVector();
      duckdb.vector_ensure_validity_writable(vector);
      const max = 0xffffffff;
      expect(() =>
        duckdb.copy_data_to_vector(vector, 0, new ArrayBuffer(8), max, max),
      ).toThrowError(sourceMessage);
      expect(() =>
        duckdb.copy_data_to_vector_validity(vector, 0, new ArrayBuffer(8), max, 2),
      ).toThrowError(sourceMessage);
    });
    test('a range ending at the end of the source copies', () => {
      const { vector } = integerChunkVector();
      duckdb.copy_data_to_vector(vector, 0, int32s([0, 7, 8, 9]), 4, 12);
      expect(readInt32s(vector, 3)).toEqual([7, 8, 9]);
    });
  });

  suite('validity', () => {
    test('copies to a writable validity mask', () => {
      const { vector } = integerChunkVector();
      expect(duckdb.vector_get_validity(vector, 8)).toBeNull();
      duckdb.vector_ensure_validity_writable(vector);
      const mask = new BigUint64Array([0b101n]);
      duckdb.copy_data_to_vector_validity(vector, 0, mask.buffer, 0, 8);
      const validity = duckdb.vector_get_validity(vector, 8);
      expect(validity).not.toBeNull();
      expect(duckdb.validity_row_is_valid(validity, 0)).toBe(true);
      expect(duckdb.validity_row_is_valid(validity, 1)).toBe(false);
      expect(duckdb.validity_row_is_valid(validity, 2)).toBe(true);
    });
  });
});
