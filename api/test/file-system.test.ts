import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { afterEach, beforeEach, expect, suite, test } from 'vitest';
import {
  DuckDBClientContext,
  DuckDBFileHandle,
  DuckDBFileSystem,
  DuckDBInstance,
  DuckDBTableFunction,
  FileFlag,
  VARCHAR,
} from '../src';
import { withConnection } from './util/testHelpers';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

suite('file system', () => {
  let dir: string;

  beforeEach(() => {
    dir = fs.mkdtempSync(
      path.join(os.tmpdir(), 'duckdb-node-api-file-system-'),
    );
  });

  afterEach(() => {
    fs.rmSync(dir, { recursive: true, force: true });
  });

  test('write, then read back what was written', async () => {
    await withConnection(async (connection) => {
      const fileSystem = connection.fileSystem;
      const filePath = path.join(dir, 'round_trip.txt');
      const data = encoder.encode('hello, file system');

      {
        using writer = fileSystem.openSync(filePath, [
          FileFlag.WRITE,
          FileFlag.CREATE,
        ]);
        expect(writer.writeSync(data)).toBe(data.length);
        expect(writer.position).toBe(data.length);
        expect(writer.getPosition()).toBe(data.length);
        expect(writer.size).toBe(data.length);
        expect(writer.getSize()).toBe(data.length);
        writer.syncSync();
      }

      expect(fs.readFileSync(filePath, 'utf-8')).toBe('hello, file system');

      using reader = fileSystem.openSync(filePath, [FileFlag.READ]);
      expect(reader.size).toBe(data.length);
      expect(reader.position).toBe(0);

      const buffer = new Uint8Array(64);
      const bytesRead = reader.readSync(buffer);
      expect(bytesRead).toBe(data.length);
      expect(decoder.decode(buffer.subarray(0, bytesRead))).toBe(
        'hello, file system',
      );
      expect(reader.position).toBe(data.length);

      // At the end of the file, a read returns no bytes rather than failing.
      expect(reader.readSync(buffer)).toBe(0);
    });
  });

  test('seek, then read part of a file', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'seek.txt');
      fs.writeFileSync(filePath, '0123456789');

      using reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      reader.seek(4);
      expect(reader.position).toBe(4);

      const buffer = new Uint8Array(3);
      expect(reader.readSync(buffer)).toBe(3);
      expect(decoder.decode(buffer)).toBe('456');
      expect(reader.position).toBe(7);

      // Reads land in the given view only, not elsewhere in its buffer.
      const backing = new Uint8Array(8).fill(0x2e);
      reader.seek(0);
      expect(reader.readSync(backing.subarray(2, 5))).toBe(3);
      expect(decoder.decode(backing)).toBe('..012...');

      // An empty buffer reads nothing and leaves the position alone.
      expect(reader.readSync(new Uint8Array(0))).toBe(0);
      expect(reader.position).toBe(3);
    });
  });

  test('append to an existing file', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'append.txt');
      fs.writeFileSync(filePath, 'abc');

      {
        using writer = connection.fileSystem.openSync(filePath, [
          FileFlag.WRITE,
          FileFlag.APPEND,
        ]);
        expect(writer.writeSync(encoder.encode('def'))).toBe(3);
      }

      expect(fs.readFileSync(filePath, 'utf-8')).toBe('abcdef');
    });
  });

  test('create new fails if the file exists', async () => {
    await withConnection(async (connection) => {
      const fileSystem = connection.fileSystem;
      const filePath = path.join(dir, 'create_new.txt');
      const flags = [FileFlag.WRITE, FileFlag.CREATE, FileFlag.CREATE_NEW];

      fileSystem.openSync(filePath, flags).closeSync();

      expect(() => fileSystem.openSync(filePath, flags)).toThrow(/exists/);
    });
  });

  test('throw the error from DuckDB when a file cannot be opened', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'missing.txt');
      expect(() =>
        connection.fileSystem.openSync(filePath, [FileFlag.READ]),
      ).toThrow(/missing\.txt/);
    });
  });

  test('a file system can be used again after an open fails', async () => {
    await withConnection(async (connection) => {
      const fileSystem = connection.fileSystem;
      expect(() =>
        fileSystem.openSync(path.join(dir, 'missing.txt'), [FileFlag.READ]),
      ).toThrow();

      const filePath = path.join(dir, 'after_failure.txt');
      fs.writeFileSync(filePath, 'ok');
      using reader = fileSystem.openSync(filePath, [FileFlag.READ]);
      expect(reader.size).toBe(2);
    });
  });

  test('throw the error from DuckDB when a handle operation fails', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'read_only.txt');
      fs.writeFileSync(filePath, 'read only');

      using reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      expect(() => reader.writeSync(encoder.encode('nope'))).toThrow(
        /read_only\.txt/,
      );
      // The handle stays usable after a failed operation.
      const buffer = new Uint8Array(4);
      expect(reader.readSync(buffer)).toBe(4);
      expect(decoder.decode(buffer)).toBe('read');
    });
  });

  test('operations on a closed handle throw', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'closed.txt');
      fs.writeFileSync(filePath, 'closed');

      using reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      reader.closeSync();

      expect(() => reader.readSync(new Uint8Array(4))).toThrow(
        'File handle closed',
      );
      expect(() => reader.writeSync(new Uint8Array(4))).toThrow(
        'File handle closed',
      );
      expect(() => reader.position).toThrow('File handle closed');
      expect(() => reader.size).toThrow('File handle closed');
      expect(() => reader.seek(0)).toThrow('File handle closed');
      expect(() => reader.syncSync()).toThrow('File handle closed');
      // Closing again does nothing, and so does the dispose at the end of
      // the scope.
      reader.closeSync();
    });
  });

  test('dispose closes the handle', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'dispose.txt');
      fs.writeFileSync(filePath, 'dispose');

      const reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      {
        using scoped = reader;
        expect(scoped.size).toBe(7);
      }
      expect(() => reader.size).toThrow('File handle closed');
    });
  });

  test('reject invalid seek positions', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'seek_bounds.txt');
      fs.writeFileSync(filePath, 'seek');

      using reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      expect(() => reader.seek(-1)).toThrow(
        'position out of non-negative safe integer range',
      );
      expect(() => reader.seek(1.5)).toThrow('position is not an integer');
      expect(() => reader.seek(Number.MAX_SAFE_INTEGER + 1)).toThrow(
        'position out of non-negative safe integer range',
      );
      expect(() => reader.seek(NaN)).toThrow('position is not an integer');
      expect(reader.position).toBe(0);
    });
  });

  test('reject invalid or missing file flags', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'invalid_flag.txt');
      fs.writeFileSync(filePath, 'x');
      const fileSystem = connection.fileSystem;
      expect(() =>
        fileSystem.openSync(filePath, [FileFlag.READ, FileFlag.INVALID]),
      ).toThrow('Invalid file flag');
      expect(() => fileSystem.openSync(filePath, [99 as FileFlag])).toThrow(
        'Invalid file flag',
      );
      expect(() => fileSystem.openSync(filePath, [])).toThrow(
        'READ, WRITE or both should be specified',
      );
    });
  });

  test('reject a path containing a null byte', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'null_byte.txt');
      fs.writeFileSync(filePath, 'x');
      expect(() =>
        connection.fileSystem.openSync(`${filePath}\0ignored`, [FileFlag.READ]),
      ).toThrow('File path must not contain null bytes');
    });
  });

  test('a file handle outlives its connection', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const filePath = path.join(dir, 'outlives.txt');
      fs.writeFileSync(filePath, 'still here');

      const connection = await instance.connect();
      using reader = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
      connection.disconnectSync();

      const buffer = new Uint8Array(10);
      expect(reader.readSync(buffer)).toBe(10);
      expect(decoder.decode(buffer)).toBe('still here');
    } finally {
      instance.closeSync();
    }
  });

  test('file system is the same object on every access', async () => {
    await withConnection(async (connection) => {
      const fileSystem = connection.fileSystem;
      expect(connection.fileSystem).toBe(fileSystem);
      expect(connection.getFileSystem()).toBe(fileSystem);
      expect(connection.clientContext.fileSystem).toBe(fileSystem);
      expect(connection.clientContext.getFileSystem()).toBe(fileSystem);
    });
  });

  test('a cached file system still throws once the connection disconnects', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const connection = await instance.connect();
      const context = connection.clientContext;
      const fileSystem = context.fileSystem;
      connection.disconnectSync();
      expect(() => context.fileSystem).toThrow('Connection disconnected');
      expect(() => connection.fileSystem).toThrow('Connection disconnected');
      expect(() =>
        fileSystem.openSync(path.join(dir, 'any.txt'), [FileFlag.READ]),
      ).toThrow('Connection disconnected');
    } finally {
      instance.closeSync();
    }
  });

  test('callback client contexts are cached per callback only', async () => {
    await withConnection(async (connection) => {
      const contexts: DuckDBClientContext[] = [];
      const fileSystems: DuckDBFileSystem[] = [];
      connection.registerTableFunction(
        DuckDBTableFunction.create({
          name: 'collect_contexts',
          bindFunction: (info) => {
            const context = info.clientContext;
            expect(info.clientContext).toBe(context);
            contexts.push(context);
            const fileSystem = context.fileSystem;
            expect(info.clientContext.fileSystem).toBe(fileSystem);
            fileSystems.push(fileSystem);
            info.addResultColumn('x', VARCHAR);
          },
          initFunction: () => {},
          mainFunction: (_info, output) => {
            output.rowCount = 0;
          },
        }),
      );

      await connection.run('SELECT * FROM collect_contexts()');
      await connection.run('SELECT * FROM collect_contexts()');

      expect(contexts).toHaveLength(2);
      expect(contexts[0]).not.toBe(contexts[1]);
      expect(fileSystems[0]).not.toBe(fileSystems[1]);
      for (const context of contexts) {
        expect(context).not.toBe(connection.clientContext);
      }
      for (const fileSystem of fileSystems) {
        expect(fileSystem).not.toBe(connection.fileSystem);
      }
    });
  });

  test('opening throws once the connection disconnects', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const filePath = path.join(dir, 'disconnected.txt');
      fs.writeFileSync(filePath, 'x');

      const connection = await instance.connect();
      const fileSystem = connection.fileSystem;
      connection.disconnectSync();
      expect(() => fileSystem.openSync(filePath, [FileFlag.READ])).toThrow(
        'Connection disconnected',
      );
      expect(() => connection.fileSystem).toThrow('Connection disconnected');
      expect(() => connection.clientContext).toThrow(
        'Connection disconnected',
      );
    } finally {
      instance.closeSync();
    }
  });

  test('a kept client context throws once the connection disconnects', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const connection = await instance.connect();
      const context = connection.clientContext;
      expect(context.connectionId).toBeTypeOf('number');
      connection.disconnectSync();
      expect(() => context.fileSystem).toThrow('Connection disconnected');
      expect(() => context.getCatalog('memory')).toThrow(
        'Connection disconnected',
      );
      expect(() => context.getConfigOption('threads')).toThrow(
        'Connection disconnected',
      );
      expect(() => context.connectionId).toThrow('Connection disconnected');
    } finally {
      instance.closeSync();
    }
  });

  test('opening throws once the instance closes', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    try {
      const filePath = path.join(dir, 'instance_closed.txt');
      fs.writeFileSync(filePath, 'x');

      const fileSystem = connection.fileSystem;
      instance.closeSync();
      expect(() => fileSystem.openSync(filePath, [FileFlag.READ])).toThrow(
        'Instance closed',
      );
    } finally {
      connection.disconnectSync();
    }
  });

  test('closing the instance closes its open file handles', async () => {
    const instance = await DuckDBInstance.create();
    const filePath = path.join(dir, 'instance_closes.txt');
    fs.writeFileSync(filePath, 'x');

    const connection = await instance.connect();
    using open = connection.fileSystem.openSync(filePath, [FileFlag.READ]);
    using alreadyClosed = connection.fileSystem.openSync(filePath, [
      FileFlag.READ,
    ]);
    alreadyClosed.closeSync();
    connection.disconnectSync();

    instance.closeSync();
    expect(() => open.size).toThrow('File handle closed');
    expect(() => alreadyClosed.size).toThrow('File handle closed');
  });

  /** Keeps the file system of a callback, and a handle opened through it. */
  function keepCallbackFileSystem(filePath: string) {
    const kept: { fileSystem?: DuckDBFileSystem; handle?: DuckDBFileHandle } =
      {};
    const tableFunction = DuckDBTableFunction.create({
      name: 'keep_file_system',
      bindFunction: (info) => {
        kept.fileSystem = info.clientContext.fileSystem;
        kept.handle = kept.fileSystem.openSync(filePath, [FileFlag.READ]);
        info.addResultColumn('x', VARCHAR);
      },
      initFunction: () => {},
      mainFunction: (_info, output) => {
        output.rowCount = 0;
      },
    });
    return { kept, tableFunction };
  }

  test('a callback file system throws once the connection disconnects', async () => {
    const instance = await DuckDBInstance.create();
    try {
      const filePath = path.join(dir, 'callback_disconnected.txt');
      fs.writeFileSync(filePath, 'x');
      const connection = await instance.connect();
      const { kept, tableFunction } = keepCallbackFileSystem(filePath);
      connection.registerTableFunction(tableFunction);
      await connection.run('SELECT * FROM keep_file_system()');
      using handle = kept.handle!;
      connection.disconnectSync();
      expect(() =>
        kept.fileSystem!.openSync(filePath, [FileFlag.READ]),
      ).toThrow('Connection disconnected');
      expect(handle.size).toBe(1);
    } finally {
      instance.closeSync();
    }
  });

  test('a callback file system throws once the instance closes', async () => {
    const instance = await DuckDBInstance.create();
    const connection = await instance.connect();
    try {
      const filePath = path.join(dir, 'callback_instance_closed.txt');
      fs.writeFileSync(filePath, 'x');
      const { kept, tableFunction } = keepCallbackFileSystem(filePath);
      connection.registerTableFunction(tableFunction);
      await connection.run('SELECT * FROM keep_file_system()');
      kept.handle!.closeSync();
      instance.closeSync();
      expect(() =>
        kept.fileSystem!.openSync(filePath, [FileFlag.READ]),
      ).toThrow('Instance closed');
    } finally {
      connection.disconnectSync();
    }
  });

  test('closing the instance closes handles opened in a callback', async () => {
    const instance = await DuckDBInstance.create();
    const filePath = path.join(dir, 'callback_instance_closes.txt');
    fs.writeFileSync(filePath, 'x');
    const connection = await instance.connect();
    const { kept, tableFunction } = keepCallbackFileSystem(filePath);
    connection.registerTableFunction(tableFunction);
    await connection.run('SELECT * FROM keep_file_system()');
    using handle = kept.handle!;
    expect(handle.size).toBe(1);
    connection.disconnectSync();

    instance.closeSync();
    expect(() => handle.size).toThrow('File handle closed');
  });

  test('use the file system of a table function callback', async () => {
    await withConnection(async (connection) => {
      const filePath = path.join(dir, 'callback.txt');
      fs.writeFileSync(filePath, 'read in bind');

      connection.registerTableFunction(
        DuckDBTableFunction.create({
          name: 'read_with_file_system',
          parameterTypes: [VARCHAR],
          bindFunction: (info) => {
            const fileSystem = info.clientContext.fileSystem;
            using reader = fileSystem.openSync(info.getParameter(0) as string, [
              FileFlag.READ,
            ]);
            const buffer = new Uint8Array(reader.size);
            const bytesRead = reader.readSync(buffer);
            info.addResultColumn('content', VARCHAR);
            info.setBindData({
              content: decoder.decode(buffer.subarray(0, bytesRead)),
            });
          },
          initFunction: (info) => {
            info.setInitData({ done: false });
          },
          mainFunction: (info, output) => {
            const initData = info.initData as { done: boolean };
            if (initData.done) {
              output.rowCount = 0;
              return;
            }
            const { content } = info.bindData as { content: string };
            output.rowCount = 1;
            const column = output.getColumnVector(0);
            column.setItem(0, content);
            column.flush();
            initData.done = true;
          },
        }),
      );

      const reader = await connection.runAndReadAll(
        'SELECT * FROM read_with_file_system($path)',
        { path: filePath },
      );
      expect(reader.getRows()).toEqual([['read in bind']]);
    });
  });
});
