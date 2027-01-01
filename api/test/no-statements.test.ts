import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { assert, describe, expect, test } from 'vitest';
import {
  DuckDBConnection,
  DuckDBInstance,
  DuckDBMaterializedResult,
  DuckDBPendingResult,
  DuckDBPendingResultState,
  DuckDBResult,
  DuckDBResultReader,
  DuckDBValue,
  ResultReturnType,
  StatementType,
} from '../src';
import { withConnection } from './util/testHelpers';

const sqlWithNoStatements = ['', '-- comment', ';'];
const streamingSql = 'select n from range(100_000) t(n)';

const openResult = /^Resource In Use Error: connection has an open result/;
const noStatementsToBind = /^Cannot bind values: the SQL has no statements$/;

type Values = DuckDBValue[] | Record<string, DuckDBValue>;

const resultMethods = ['run', 'stream'] as const;
const startMethods = ['start', 'startStream'] as const;
const methods = [...resultMethods, ...startMethods] as const;

const readerMethods = [
  'runAndRead',
  'runAndReadAll',
  'streamAndRead',
  'streamAndReadAll',
  'startThenRead',
  'startThenReadAll',
  'startStreamThenRead',
  'startStreamThenReadAll',
] as const;
const readUntilMethods = [
  'runAndReadUntil',
  'streamAndReadUntil',
  'startThenReadUntil',
  'startStreamThenReadUntil',
] as const;

/** Calls the method, and gets the result if it returns a pending one. */
async function getResult(
  connection: DuckDBConnection,
  method: (typeof methods)[number],
  sql: string,
  values?: Values
): Promise<DuckDBResult> {
  const returned = await connection[method](sql, values);
  return returned instanceof DuckDBPendingResult
    ? returned.getResult()
    : returned;
}

async function assertEmptyResult(result: DuckDBResult) {
  assert.instanceOf(result, DuckDBMaterializedResult);
  assert.equal(result.columnCount, 0);
  assert.equal(result.rowCount, 0);
  assert.equal(result.chunkCount, 0);
  assert.equal(result.rowsChanged, 0);
  assert.equal(result.isStreaming, false);
  assert.equal(result.statementType, StatementType.INVALID);
  assert.equal(result.returnType, ResultReturnType.QUERY_RESULT);
  assert.deepEqual(await result.getRows(), []);
}

function assertEmptyReader(reader: DuckDBResultReader) {
  assert.equal(reader.columnCount, 0);
  assert.equal(reader.currentRowCount, 0);
  assert.equal(reader.statementType, StatementType.INVALID);
  assert.deepEqual(reader.getRows(), []);
}

async function assertQueryWorks(connection: DuckDBConnection) {
  const reader = await connection.runAndReadAll('select 1 as x');
  assert.deepEqual(reader.getRows(), [[1]]);
}

describe('SQL with no statements', () => {
  for (const sql of sqlWithNoStatements) {
    describe(JSON.stringify(sql), () => {
      for (const method of methods) {
        test(`${method}: empty result`, async () => {
          await withConnection(async (connection) => {
            for (const values of [undefined, [], {}]) {
              await assertEmptyResult(
                await getResult(connection, method, sql, values)
              );
            }
            await assertQueryWorks(connection);
          });
        });
        test(`${method}: rejects values`, async () => {
          await withConnection(async (connection) => {
            for (const values of [[1], [null], { a: 1 }]) {
              await expect(connection[method](sql, values)).rejects.toThrow(
                noStatementsToBind
              );
            }
            await assertQueryWorks(connection);
          });
        });
      }
      test('reader methods: empty', async () => {
        await withConnection(async (connection) => {
          for (const method of readerMethods) {
            assertEmptyReader(await connection[method](sql));
            assertEmptyReader(await connection[method](sql, []));
          }
          for (const method of readUntilMethods) {
            assertEmptyReader(await connection[method](sql, 10));
            assertEmptyReader(await connection[method](sql, 10, []));
          }
        });
      });
      test('extractStatements: count of 0', async () => {
        await withConnection(async (connection) => {
          const extracted = await connection.extractStatements(sql);
          assert.equal(extracted.count, 0);
          await expect(extracted.prepare(0)).rejects.toThrow(
            new RangeError('statement index 0 is out of range (count: 0)')
          );
        });
      });
      test('prepare: rejects', async () => {
        await withConnection(async (connection) => {
          await expect(connection.prepare(sql)).rejects.toThrow(
            /^Invalid Input Error: No statement to prepare!$/
          );
        });
      });
      test('getTableNames: empty list', async () => {
        await withConnection(async (connection) => {
          assert.deepEqual(connection.getTableNames(sql, false), []);
        });
      });
    });
  }

  describe('pending result', () => {
    for (const method of startMethods) {
      test(`${method}: ready at once`, async () => {
        await withConnection(async (connection) => {
          const pending = await connection[method]('');
          assert.equal(pending.runTask(), DuckDBPendingResultState.RESULT_READY);
          assert.equal(pending.runTask(), DuckDBPendingResultState.RESULT_READY);
          await pending.runAllTasks();
          await assertEmptyResult(await pending.getResult());
        });
      });
      test(`${method}: result can be gotten once`, async () => {
        await withConnection(async (connection) => {
          const alreadyExecuted = /^Pending result already executed$/;
          const pending = await connection[method]('');
          const resultPromise = pending.getResult();
          for (let i = 0; i < 2; i++) {
            assert.throws(() => pending.runTask(), alreadyExecuted);
            for (const call of [
              () => pending.runAllTasks(),
              () => pending.getResult(),
              () => pending.read(),
              () => pending.readAll(),
              () => pending.readUntil(1),
            ]) {
              await expect(call()).rejects.toThrow(alreadyExecuted);
            }
            await resultPromise;
          }
          await assertEmptyResult(await resultPromise);
        });
      });
      test(`${method}: closing`, async () => {
        await withConnection(async (connection) => {
          const destroyed = /^Pending result destroyed$/;
          const pending = await connection[method]('');
          pending.closeSync();
          pending.closeSync();
          assert.throws(() => pending.runTask(), destroyed);
          await expect(pending.runAllTasks()).rejects.toThrow(destroyed);
          await expect(pending.getResult()).rejects.toThrow(destroyed);
          await expect(pending.readAll()).rejects.toThrow(destroyed);
        });
      });
      test(`${method}: closing leaves a gotten result open`, async () => {
        await withConnection(async (connection) => {
          const pending = await connection[method]('');
          const result = await pending.getResult();
          pending.closeSync();
          pending.closeSync();
          assert.throws(() => pending.runTask(), /^Pending result destroyed$/);
          await assertEmptyResult(result);
        });
      });
      test(`${method}: using`, async () => {
        await withConnection(async (connection) => {
          let pending: DuckDBPendingResult;
          {
            using scoped = await connection[method]('');
            pending = scoped;
          }
          assert.throws(() => pending.runTask(), /^Pending result destroyed$/);
        });
      });
      test(`${method}: still works after disconnecting`, async () => {
        await withConnection(async (connection) => {
          const pending = await connection[method]('');
          connection.disconnectSync();
          await pending.runAllTasks();
          await assertEmptyResult(await pending.getResult());
        });
      });
    }
  });

  test('rejects while a stream is open, and leaves the stream alone', async () => {
    await withConnection(async (connection) => {
      const stream = await connection.stream(streamingSql);
      let rowCount = (await stream.fetchChunk())!.rowCount;
      await expect(connection.run('')).rejects.toThrow(openResult);
      for (const method of methods) {
        await expect(connection[method]('', [])).rejects.toThrow(openResult);
      }
      for await (const rows of stream.yieldRows()) {
        rowCount += rows.length;
      }
      assert.equal(rowCount, 100_000);
      for (const method of methods) {
        await assertEmptyResult(await getResult(connection, method, '', []));
      }
    });
  });

  test('rejects on a disconnected connection', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('select 1');
      connection.disconnectSync();
      await expect(connection.run('')).rejects.toThrow(
        /^Failed to query: connection disconnected$/
      );
      for (const method of methods) {
        await expect(connection[method]('', [])).rejects.toThrow(
          /^Failed to extract statements: connection disconnected$/
        );
      }
      await expect(connection.extractStatements('')).rejects.toThrow(
        /^Failed to extract statements: connection disconnected$/
      );
      await expect(extracted.prepare(0)).rejects.toThrow(
        /^Failed to prepare extracted statement: connection disconnected$/
      );
    });
  });
});

describe('SQL that is not empty', () => {
  test('a syntax error rejects with the parser message', async () => {
    await withConnection(async (connection) => {
      const parserError =
        /^Failed to extract statements: Parser Error: syntax error at or near "selec"/;
      await expect(connection.extractStatements('selec')).rejects.toThrow(
        parserError
      );
      for (const method of methods) {
        for (const values of [[], [1]]) {
          await expect(connection[method]('selec', values)).rejects.toThrow(
            parserError
          );
        }
      }
    });
  });

  for (const sql of [
    'select 11; -- comment',
    ';;select 11',
    'set threads = 1;;select 11;',
  ]) {
    test(`empty parts are ignored: ${sql}`, async () => {
      await withConnection(async (connection) => {
        for (const method of methods) {
          for (const values of [undefined, []]) {
            const result = await getResult(connection, method, sql, values);
            assert.equal(result.statementType, StatementType.SELECT);
            assert.deepEqual(await result.getRows(), [[11]]);
          }
        }
      });
    });
  }

  test('extracted statement index past the end', async () => {
    await withConnection(async (connection) => {
      const extracted = await connection.extractStatements('select 1; select 2');
      await expect(extracted.prepare(2)).rejects.toThrow(
        new RangeError('statement index 2 is out of range (count: 2)')
      );
    });
  });

  test('a statement with no columns keeps its statement type', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'no-statements-'));
    try {
      const target = join(directory, 'export').replaceAll("'", "''");
      const instance = await DuckDBInstance.create();
      const connection = await instance.connect();
      await connection.run(`export database '${target}'`);
      for (const method of methods) {
        const result = await getResult(
          connection,
          method,
          `import database '${target}'`,
          []
        );
        assert.equal(result.columnCount, 0);
        assert.equal(result.statementType, StatementType.PRAGMA);
        result.closeSync();
      }
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  });
});
