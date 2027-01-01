import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, assert, beforeEach, expect, suite, test } from 'vitest';
import {
  BOOLEAN,
  DuckDBConnection,
  DuckDBCopyBindFunction,
  DuckDBCopyFinalizeFunction,
  DuckDBCopyFunction,
  DuckDBCopyGlobalInitFunction,
  DuckDBCopySinkFunction,
  DuckDBListValue,
  DuckDBStructValue,
  DuckDBTableFunction,
  DuckDBTupleValue,
  FileFlag,
  INTEGER,
  VARCHAR,
} from '../src';
import { withConnection } from './util/testHelpers';

const encoder = new TextEncoder();

// A table function with everything a COPY FROM reader needs set.
function createReader(name: string): DuckDBTableFunction {
  return DuckDBTableFunction.create({
    name,
    parameterTypes: [VARCHAR],
    bindFunction: () => {},
    initFunction: () => {},
    mainFunction: (_info, output) => {
      output.rowCount = 0;
    },
  });
}

interface WriterState {
  path: string;
  values: number[];
  sinkCalls: number;
}

// A working writer of the first column's INTEGER values; tests replace one
// callback at a time.
function registerWriter(
  connection: DuckDBConnection,
  {
    bindFunction,
    globalInitFunction,
    sinkFunction,
    finalizeFunction,
  }: {
    bindFunction?: DuckDBCopyBindFunction;
    globalInitFunction?: DuckDBCopyGlobalInitFunction;
    sinkFunction?: DuckDBCopySinkFunction;
    finalizeFunction?: DuckDBCopyFinalizeFunction;
  } = {},
) {
  using copyFunction = DuckDBCopyFunction.create({
    name: 'my_format',
    bindFunction:
      bindFunction ??
      ((info) => {
        info.setBindData({ columnCount: info.columnCount });
      }),
    globalInitFunction:
      globalInitFunction ??
      ((info) => {
        const state: WriterState = {
          path: info.filePath,
          values: [],
          sinkCalls: 0,
        };
        info.setGlobalState(state);
      }),
    sinkFunction:
      sinkFunction ??
      ((info, input) => {
        const state = info.globalState as WriterState;
        state.values.push(...(input.getColumnValues(0) as number[]));
        state.sinkCalls++;
      }),
    finalizeFunction:
      finalizeFunction ??
      ((info) => {
        const state = info.globalState as WriterState;
        using file = info.clientContext.fileSystem.openSync(state.path, [
          FileFlag.WRITE,
          FileFlag.CREATE,
        ]);
        file.writeSync(
          encoder.encode(`${state.sinkCalls}:${state.values.join(',')}`),
        );
      }),
  });
  connection.registerCopyFunction(copyFunction);
}

suite('copy functions', () => {
  let dir: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-node-api-copy-'));
  });

  afterEach(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  test('create', () => {
    const copyFunction = new DuckDBCopyFunction();
    copyFunction.setName('my_format');
    copyFunction.setExtraInfo({ key: 'value' });
    copyFunction.destroySync();
  });

  test('create with every field', () => {
    const copyFunction = DuckDBCopyFunction.create({
      name: 'my_format',
      bindFunction: () => {},
      globalInitFunction: () => {},
      sinkFunction: () => {},
      finalizeFunction: () => {},
      copyFromFunction: createReader('my_reader'),
      extraInfo: { key: 'value' },
    });
    copyFunction.destroySync();
  });

  test('setters throw after destroy', () => {
    const copyFunction = DuckDBCopyFunction.create({
      name: 'my_format',
      bindFunction: () => {},
    });
    copyFunction.destroySync();
    // Destroying twice does nothing.
    copyFunction.destroySync();
    const destroyed = 'Copy function has been destroyed';
    assert.throws(() => copyFunction.setName('my_format'), destroyed);
    assert.throws(() => copyFunction.setBindFunction(() => {}), destroyed);
    assert.throws(() => copyFunction.setGlobalInitFunction(() => {}), destroyed);
    assert.throws(() => copyFunction.setSinkFunction(() => {}), destroyed);
    assert.throws(() => copyFunction.setFinalizeFunction(() => {}), destroyed);
    assert.throws(() => copyFunction.setExtraInfo({}), destroyed);
  });

  test('using destroys the function after it is registered', async () => {
    await withConnection(async (connection) => {
      let escaped: DuckDBCopyFunction;
      {
        using copyFunction = DuckDBCopyFunction.create({
          name: 'my_format',
          sinkFunction: () => {},
        });
        connection.registerCopyFunction(copyFunction);
        escaped = copyFunction;
      }
      assert.throws(
        () => escaped.setName('other'),
        'Copy function has been destroyed',
      );
      // The registered function still works.
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1 as i) to '${filePath}' (format my_format)`,
      );
    });
  });

  test('register needs a name, and a sink or a COPY FROM table function', async () => {
    await withConnection(async (connection) => {
      const failure = 'Failed to register copy function';

      const unnamed = new DuckDBCopyFunction();
      unnamed.setSinkFunction(() => {});
      assert.throws(() => connection.registerCopyFunction(unnamed), failure);

      // Bind, global init and finalize on their own are not enough.
      const neither = DuckDBCopyFunction.create({
        name: 'my_format',
        bindFunction: () => {},
        globalInitFunction: () => {},
        finalizeFunction: () => {},
      });
      assert.throws(() => connection.registerCopyFunction(neither), failure);

      // A sink on its own is.
      connection.registerCopyFunction(
        DuckDBCopyFunction.create({
          name: 'my_format',
          sinkFunction: () => {},
        }),
      );

      // So is a COPY FROM table function on its own.
      connection.registerCopyFunction(
        DuckDBCopyFunction.create({
          name: 'my_format_from',
          copyFromFunction: createReader('my_reader'),
        }),
      );
    });
  });

  test('registering a name that is already a format does nothing', async () => {
    await withConnection(async (connection) => {
      const sinks: string[] = [];
      const create = (name: string, tag: string) =>
        DuckDBCopyFunction.create({
          name,
          sinkFunction: () => {
            sinks.push(tag);
          },
        });
      connection.registerCopyFunction(create('my_format', 'first'));
      connection.registerCopyFunction(create('my_format', 'second'));
      connection.registerCopyFunction(create('csv', 'csv'));
      await connection.run(
        `copy (select 1 as i) to '${path.join(dir, 'out.my_format')}' (format my_format)`,
      );
      const csvPath = path.join(dir, 'out.csv');
      await connection.run(
        `copy (select 1 as i) to '${csvPath}' (format csv)`,
      );
      expect(sinks).toEqual(['first']);
      expect(fs.readFileSync(csvPath, 'utf8')).toBe('i\n1\n');
    });
  });

  test('a COPY FROM table function is copied as it is at the call', async () => {
    await withConnection(async (connection) => {
      const reader = new DuckDBTableFunction();
      reader.setName('my_reader');
      reader.addParameter(VARCHAR);
      const copyFunction = new DuckDBCopyFunction();
      copyFunction.setName('my_format');

      // Incomplete, so ignored; completing it afterwards doesn't help.
      copyFunction.setCopyFromFunction(reader);
      reader.setBindFunction(() => {});
      reader.setInitFunction(() => {});
      reader.setMainFunction((_info, output) => {
        output.rowCount = 0;
      });
      assert.throws(
        () => connection.registerCopyFunction(copyFunction),
        'Failed to register copy function',
      );

      // Set again now that it is complete.
      copyFunction.setCopyFromFunction(reader);
      connection.registerCopyFunction(copyFunction);
    });
  });

  test('write a file with COPY TO', async () => {
    await withConnection(async (connection) => {
      registerWriter(connection);
      const filePath = path.join(dir, 'out.my_format');
      const result = await connection.run(
        `copy (select range::integer as i from range(5)) to '${filePath}' (format my_format)`,
      );
      expect(result.rowsChanged).toBe(5);
      expect(fs.readFileSync(filePath, 'utf8')).toBe('1:0,1,2,3,4');
    });
  });

  test('rows spanning several chunks reach the sink one chunk at a time', async () => {
    await withConnection(async (connection) => {
      registerWriter(connection);
      const rowCount = 2048 * 2 + 5;
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select range::integer as i from range(${rowCount})) to '${filePath}' (format my_format)`,
      );
      const [sinkCalls, values] = fs
        .readFileSync(filePath, 'utf8')
        .split(':');
      expect(Number(sinkCalls)).toBe(3);
      expect(values.split(',').map(Number)).toEqual(
        Array.from({ length: rowCount }, (_, i) => i),
      );
    });
  });

  test('no rows still runs global init and finalize', async () => {
    await withConnection(async (connection) => {
      registerWriter(connection);
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1::integer as i where false) to '${filePath}' (format my_format)`,
      );
      expect(fs.readFileSync(filePath, 'utf8')).toBe('0:');
    });
  });

  test('an existing target file is replaced through a temporary path', async () => {
    await withConnection(async (connection) => {
      let initPath = '';
      registerWriter(connection, {
        globalInitFunction: (info) => {
          initPath = info.getFilePath();
          const state: WriterState = {
            path: initPath,
            values: [],
            sinkCalls: 0,
          };
          info.setGlobalState(state);
        },
      });
      const filePath = path.join(dir, 'out.my_format');
      fs.writeFileSync(filePath, 'old');
      await connection.run(
        `copy (select range::integer as i from range(3)) to '${filePath}' (format my_format)`,
      );
      // The writer got a temporary name next to the target, and DuckDB
      // renamed the file into place after finalize.
      expect(path.dirname(initPath)).toBe(dir);
      expect(path.basename(initPath)).not.toBe('out.my_format');
      expect(path.basename(initPath)).toMatch(/out\.my_format$/);
      expect(fs.readdirSync(dir)).toEqual(['out.my_format']);
      expect(fs.readFileSync(filePath, 'utf8')).toBe('1:0,1,2');
    });
  });

  test('PARTITION_BY runs global init and finalize once per partition', async () => {
    await withConnection(async (connection) => {
      const partition = (filePath: string) =>
        path
          .dirname(path.relative(dir, filePath))
          .split(path.sep)
          .join('/');
      const events: string[] = [];
      registerWriter(connection, {
        bindFunction: (info) => {
          events.push('bind');
          info.setBindData({ columnCount: info.columnCount });
        },
        globalInitFunction: (info) => {
          events.push(`init ${partition(info.filePath)}`);
          const state: WriterState = {
            path: info.filePath,
            values: [],
            sinkCalls: 0,
          };
          info.setGlobalState(state);
        },
        finalizeFunction: (info) => {
          const state = info.getGlobalState() as WriterState;
          events.push(`finalize ${partition(state.path)}`);
          fs.writeFileSync(
            state.path,
            state.values.sort((a, b) => a - b).join(','),
          );
        },
      });
      const root = path.join(dir, 'out');
      await connection.run(
        `copy (select range % 2 as k, range::integer as i from range(6)) to '${root}' (format my_format, partition_by (k))`,
      );
      // The partition column itself is not written.
      expect(events.sort()).toEqual([
        'bind',
        'finalize out/k=0',
        'finalize out/k=1',
        'init out/k=0',
        'init out/k=1',
      ]);
      const [file0] = fs.readdirSync(path.join(root, 'k=0'));
      const [file1] = fs.readdirSync(path.join(root, 'k=1'));
      expect(fs.readFileSync(path.join(root, 'k=0', file0), 'utf8')).toBe(
        '0,2,4',
      );
      expect(fs.readFileSync(path.join(root, 'k=1', file1), 'utf8')).toBe(
        '1,3,5',
      );
    });
  });

  test('bind sees the columns and the options', async () => {
    await withConnection(async (connection) => {
      const seen: {
        columnCount?: number;
        columnTypes?: string[];
        firstColumnType?: string;
        options?: unknown;
      } = {};
      registerWriter(connection, {
        bindFunction: (info) => {
          seen.columnCount = info.getColumnCount();
          seen.columnTypes = info.columnTypes.map(String);
          seen.firstColumnType = String(info.getColumnType(0));
          seen.options = info.options;
        },
      });
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1::integer as i, 'a' as s, true as b) to '${filePath}' (format my_format, token 'abc', count 7, flags ('x', 'y'), single ('z'), mixed (1, 'a'))`,
      );
      expect(seen.columnCount).toBe(3);
      expect(seen.columnTypes).toEqual([
        String(INTEGER),
        String(VARCHAR),
        String(BOOLEAN),
      ]);
      expect(seen.firstColumnType).toBe(String(INTEGER));
      assert.instanceOf(seen.options, DuckDBStructValue);
      const { entries } = seen.options as DuckDBStructValue;
      expect(Object.keys(entries).sort()).toEqual([
        'COUNT',
        'FLAGS',
        'MIXED',
        'SINGLE',
        'TOKEN',
      ]);
      expect(entries.TOKEN).toBe('abc');
      expect(entries.COUNT).toBe(7);
      assert.instanceOf(entries.FLAGS, DuckDBListValue);
      expect((entries.FLAGS as DuckDBListValue).items).toEqual(['x', 'y']);
      expect(entries.SINGLE).toBe('z');
      assert.instanceOf(entries.MIXED, DuckDBTupleValue);
      expect((entries.MIXED as DuckDBTupleValue).items).toEqual([1, 'a']);
    });
  });

  test('the options are null when no options are given', async () => {
    await withConnection(async (connection) => {
      let options: unknown = 'unset';
      registerWriter(connection, {
        bindFunction: (info) => {
          options = info.getOptions();
        },
      });
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
      );
      expect(options).toBeNull();
    });
  });

  test('bind data, global state and extra info reach every callback', async () => {
    await withConnection(async (connection) => {
      const seen: Record<string, unknown[]> = {};
      connection.registerCopyFunction(
        DuckDBCopyFunction.create({
          name: 'my_format',
          extraInfo: { extra: 'info' },
          bindFunction: (info) => {
            seen.bind = [info.extraInfo, info.getExtraInfo()];
            info.setBindData({ bound: true });
          },
          globalInitFunction: (info) => {
            seen.init = [info.extraInfo, info.bindData, info.getBindData()];
            info.setGlobalState({ state: 'global' });
          },
          sinkFunction: (info) => {
            seen.sink = [
              info.extraInfo,
              info.bindData,
              info.globalState,
              info.getExtraInfo(),
              info.getBindData(),
              info.getGlobalState(),
            ];
          },
          finalizeFunction: (info) => {
            seen.finalize = [
              info.extraInfo,
              info.bindData,
              info.globalState,
              info.getExtraInfo(),
              info.getBindData(),
              info.getGlobalState(),
            ];
          },
        }),
      );
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
      );
      const extra = { extra: 'info' };
      const bound = { bound: true };
      const state = { state: 'global' };
      expect(seen.bind).toEqual([extra, extra]);
      expect(seen.init).toEqual([extra, bound, bound]);
      expect(seen.sink).toEqual([extra, bound, state, extra, bound, state]);
      expect(seen.finalize).toEqual([
        extra,
        bound,
        state,
        extra,
        bound,
        state,
      ]);
    });
  });

  test('the client context in every callback is the copying connection', async () => {
    await withConnection(async (connection) => {
      const expected = connection.clientContext.connectionId;
      const ids: number[] = [];
      const cached: boolean[] = [];
      connection.registerCopyFunction(
        DuckDBCopyFunction.create({
          name: 'my_format',
          bindFunction: (info) => {
            ids.push(info.clientContext.connectionId);
            cached.push(info.clientContext === info.getClientContext());
          },
          globalInitFunction: (info) => {
            ids.push(info.clientContext.connectionId);
            cached.push(info.clientContext === info.getClientContext());
          },
          sinkFunction: (info) => {
            ids.push(info.clientContext.connectionId);
            cached.push(info.clientContext === info.getClientContext());
          },
          finalizeFunction: (info) => {
            ids.push(info.clientContext.connectionId);
            cached.push(info.clientContext === info.getClientContext());
          },
        }),
      );
      const filePath = path.join(dir, 'out.my_format');
      await connection.run(
        `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
      );
      expect(ids).toEqual([expected, expected, expected, expected]);
      expect(cached).toEqual([true, true, true, true]);
    });
  });

  test('finalize does not run when the COPY fails', async () => {
    await withConnection(async (connection) => {
      const events: string[] = [];
      registerWriter(connection, {
        sinkFunction: (info) => {
          events.push('sink');
          info.setError('my_sink_error');
        },
        finalizeFunction: () => {
          events.push('finalize');
        },
      });
      const filePath = path.join(dir, 'out.my_format');
      await expect(
        connection.run(
          `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
        ),
      ).rejects.toThrow('my_sink_error');
      expect(events).toEqual(['sink']);
    });
  });

  for (const [stage, message] of [
    ['bind', 'my_bind_error'],
    ['global init', 'my_init_error'],
    ['sink', 'my_sink_error'],
    ['finalize', 'my_finalize_error'],
  ] as const) {
    test(`error handling (exception in ${stage} function)`, async () => {
      await withConnection(async (connection) => {
        const fail = () => {
          throw new Error(message);
        };
        registerWriter(connection, {
          bindFunction: stage === 'bind' ? fail : undefined,
          globalInitFunction: stage === 'global init' ? fail : undefined,
          sinkFunction: stage === 'sink' ? fail : undefined,
          finalizeFunction: stage === 'finalize' ? fail : undefined,
        });
        const filePath = path.join(dir, 'out.my_format');
        await expect(
          connection.run(
            `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
          ),
        ).rejects.toThrow(message);
      });
    });
    test(`error handling (set error in ${stage} function)`, async () => {
      await withConnection(async (connection) => {
        registerWriter(connection, {
          bindFunction:
            stage === 'bind' ? (info) => info.setError(message) : undefined,
          globalInitFunction:
            stage === 'global init'
              ? (info) => info.setError(message)
              : undefined,
          sinkFunction:
            stage === 'sink' ? (info) => info.setError(message) : undefined,
          finalizeFunction:
            stage === 'finalize'
              ? (info) => info.setError(message)
              : undefined,
        });
        const filePath = path.join(dir, 'out.my_format');
        await expect(
          connection.run(
            `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
          ),
        ).rejects.toThrow(message);
      });
    });
  }

  test('error handling (non-Error thrown in sink function)', async () => {
    await withConnection(async (connection) => {
      registerWriter(connection, {
        sinkFunction: () => {
          throw 'my_sink_error';
        },
      });
      const filePath = path.join(dir, 'out.my_format');
      await expect(
        connection.run(
          `copy (select 1::integer as i) to '${filePath}' (format my_format)`,
        ),
      ).rejects.toThrow('Invalid Input Error: my_sink_error');
    });
  });

  test('read with COPY FROM through a table function', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table target (a integer, b varchar)');
      const seen: {
        resultColumnCount?: number;
        columns?: string[];
        path?: unknown;
        rows?: unknown;
      } = {};

      using reader = DuckDBTableFunction.create({
        name: 'my_format_reader',
        parameterTypes: [VARCHAR],
        namedParameterTypes: { rows: INTEGER },
        bindFunction: (info) => {
          seen.resultColumnCount = info.resultColumnCount;
          seen.columns = [];
          for (let i = 0; i < info.getResultColumnCount(); i++) {
            seen.columns.push(
              `${info.getResultColumnName(i)} ${info.getResultColumnType(i)}`,
            );
          }
          seen.path = info.getParameter(0);
          seen.rows = info.getNamedParameter('rows');
          info.setBindData({ rows: seen.rows });
        },
        initFunction: (info) => {
          info.setInitData({ done: false });
        },
        mainFunction: (info, output) => {
          const { rows } = info.bindData as { rows: number };
          const initData = info.initData as { done: boolean };
          if (initData.done) {
            output.rowCount = 0;
            return;
          }
          output.rowCount = rows;
          const a = output.getColumnVector(0);
          const b = output.getColumnVector(1);
          for (let i = 0; i < rows; i++) {
            a.setItem(i, 10 + i);
            b.setItem(i, `row_${i}`);
          }
          a.flush();
          b.flush();
          initData.done = true;
        },
      });
      using copyFunction = DuckDBCopyFunction.create({
        name: 'my_format',
        copyFromFunction: reader,
      });
      connection.registerCopyFunction(copyFunction);

      const result = await connection.run(
        "copy target from 'input.my_format' (format my_format, rows 3)",
      );
      expect(result.rowsChanged).toBe(3);
      expect(seen).toEqual({
        resultColumnCount: 2,
        columns: ['a INTEGER', 'b VARCHAR'],
        path: 'input.my_format',
        rows: 3,
      });

      const rows = await connection.runAndReadAll(
        'select a, b from target order by a',
      );
      expect(rows.getRows()).toEqual([
        [10, 'row_0'],
        [11, 'row_1'],
        [12, 'row_2'],
      ]);
    });
  });
});
