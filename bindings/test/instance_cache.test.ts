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
  test('sharing an instance without a config', async () => {
    const cache = duckdb.create_instance_cache();
    // Unnamed in-memory databases aren't cached.
    const db1 = await duckdb.get_or_create_from_cache(cache, ':memory:shared');
    const db2 = await duckdb.get_or_create_from_cache(cache, ':memory:shared');
    try {
      const connection1 = await duckdb.connect(db1);
      const connection2 = await duckdb.connect(db2);
      try {
        await duckdb.query(connection1, 'create table t as from range(3)');
        const result = await duckdb.query(connection2, 'from t');
        expect(duckdb.row_count(result)).toBe(3);
      } finally {
        duckdb.disconnect_sync(connection1);
        duckdb.disconnect_sync(connection2);
      }
    } finally {
      duckdb.close_sync(db1);
      duckdb.close_sync(db2);
    }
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
  test('sharing an instance with configs', async () => {
    const cache = duckdb.create_instance_cache();
    const createConfig = (...options: [string, string][]) => {
      const config = duckdb.create_config();
      for (const [name, option] of options) {
        duckdb.set_config(config, name, option);
      }
      return config;
    };
    const config = createConfig(['threads', '2'], ['memory_limit', '1GB']);
    const db = await duckdb.get_or_create_from_cache(cache, ':memory:shared', config);
    try {
      // The same config, or another with the same options.
      for (const sameConfig of [
        config,
        createConfig(['memory_limit', '1GB'], ['threads', '3'], ['threads', '2']),
      ]) {
        const db2 = await duckdb.get_or_create_from_cache(cache, ':memory:shared', sameConfig);
        duckdb.close_sync(db2);
      }
      // DuckDB compares the options that were given, including refused ones.
      const refusedOptionConfig = createConfig(['threads', '2'], ['memory_limit', '1GB']);
      expect(() =>
        duckdb.set_config(refusedOptionConfig, 'threads', 'abc'),
      ).toThrowError(/^Failed to set config$/);
      for (const otherConfig of [
        undefined,
        createConfig(['threads', '3'], ['memory_limit', '1GB']),
        refusedOptionConfig,
      ]) {
        await expect(
          duckdb.get_or_create_from_cache(cache, ':memory:shared', otherConfig),
        ).rejects.toThrowError(
          /Can't open a connection to same database file with a different configuration/,
        );
      }
    } finally {
      duckdb.close_sync(db);
    }
  });
});
