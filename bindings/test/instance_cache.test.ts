import duckdb from '@duckdb/node-bindings';
import path from 'node:path';
import { expect, suite, test } from 'vitest';
import { getDuckDBApi } from './utils/getDuckDBApi';

const pathInMissingDirectory = path.join(__dirname, 'no_such_directory', 'test.db');

suite('instance_cache', () => {
  test('create', async () => {
    const cache = duckdb.create_instance_cache();
    expect(cache).toBeTruthy();
  });
  test('empty path', async () => {
    const cache = duckdb.create_instance_cache();
    const db1 = await duckdb.get_or_create_from_cache(cache, '');
    expect(db1).toBeTruthy();
    const db2 = await duckdb.get_or_create_from_cache(cache, '');
    expect(db2).toStrictEqual(db1);
  });
  test('memory path', async () => {
    const cache = duckdb.create_instance_cache();
    const db1 = await duckdb.get_or_create_from_cache(cache, ':memory:');
    expect(db1).toBeTruthy();
    const db2 = await duckdb.get_or_create_from_cache(cache, ':memory:');
    expect(db2).toStrictEqual(db1);
  });
  test('default duckdb_api without a config', async () => {
    const cache = duckdb.create_instance_cache();
    const db = await duckdb.get_or_create_from_cache(cache);
    try {
      expect(await getDuckDBApi(db)).toBe('node-neo-bindings');
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('failing without a config', async () => {
    const cache = duckdb.create_instance_cache();
    await expect(
      duckdb.get_or_create_from_cache(cache, pathInMissingDirectory),
    ).rejects.toThrowError(/^IO Error: Cannot open file /);
  });
  test('reusing a config', async () => {
    const cache = duckdb.create_instance_cache();
    const config = duckdb.create_config();
    duckdb.set_config(config, 'duckdb_api', 'my_duckdb_api');
    await expect(
      duckdb.get_or_create_from_cache(cache, pathInMissingDirectory, config),
    ).rejects.toThrowError(/^IO Error: Cannot open file /);
    // The config is still usable, with its options, after a failed open and
    // after an open whose database was closed.
    for (let i = 0; i < 2; i++) {
      const db = await duckdb.get_or_create_from_cache(cache, ':memory:', config);
      try {
        expect(await getDuckDBApi(db)).toBe('my_duckdb_api');
      } finally {
        duckdb.close_sync(db);
      }
    }
  });
});
