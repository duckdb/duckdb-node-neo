import duckdb from '@duckdb/node-bindings';
import path from 'node:path';
import { expect, suite, test } from 'vitest';
import { getDuckDBApi } from './utils/getDuckDBApi';

const pathInMissingDirectory = path.join(__dirname, 'no_such_directory', 'test.db');

suite('open', () => {
  test('no args', async () => {
    const db = await duckdb.open();
    try {
      expect(db).toBeTruthy();
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('memory arg', async () => {
    const db = await duckdb.open(':memory:');
    try {
      expect(db).toBeTruthy();
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('with config', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'custom_user_agent', 'my_user_agent');
    const db = await duckdb.open(':memory:', config);
    try {
      expect(db).toBeTruthy();
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('failing without a config', async () => {
    await expect(duckdb.open(pathInMissingDirectory)).rejects.toThrowError(
      /^IO Error: Cannot open file /,
    );
  });
  test('reusing a config', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'duckdb_api', 'my_duckdb_api');
    await expect(
      duckdb.open(pathInMissingDirectory, config),
    ).rejects.toThrowError(/^IO Error: Cannot open file /);
    // The config is still usable, with its options, after a failed open and
    // after an open whose database was closed.
    for (let i = 0; i < 2; i++) {
      const db = await duckdb.open(':memory:', config);
      try {
        expect(await getDuckDBApi(db)).toBe('my_duckdb_api');
      } finally {
        duckdb.close_sync(db);
      }
    }
  });
  test('close', async () => {
    const db = await duckdb.open();
    try {
      expect(db).toBeTruthy();
      duckdb.close_sync(db);
      await expect(async () => await duckdb.connect(db)).rejects.toStrictEqual(
        new Error('Failed to connect: instance closed'),
      );
      // double-close should be a no-op
      duckdb.close_sync(db);
    } finally {
      duckdb.close_sync(db);
    }
  });
});
