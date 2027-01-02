import duckdb from '@duckdb/node-bindings';
import { expect, suite, test } from 'vitest';
import { expectResult } from './utils/expectResult';
import { data } from './utils/expectedVectors';
import { getConfigOption } from './utils/getConfigOption';

/** Opens a database, and returns the values of the named VARCHAR settings. */
async function openAndGet(
  config: duckdb.Config,
  ...names: string[]
): Promise<string[]> {
  const db = await duckdb.open(':memory:', config);
  try {
    const values: string[] = [];
    for (const name of names) {
      values.push(await getConfigOption(db, name));
    }
    return values;
  } finally {
    duckdb.close_sync(db);
  }
}

suite('config', () => {
  test('config_count', () => {
    expect(duckdb.config_count()).toBe(405);
  });
  test('get_config_flag', () => {
    expect(duckdb.get_config_flag(0).name).toBe('access_mode');
    expect(duckdb.get_config_flag(duckdb.config_count() - 1).name).toBe(
      'whoami_started_at',
    );
  });
  test('get_config_flag out of bounds', () => {
    for (const index of [duckdb.config_count(), 2 ** 32, Number.MAX_SAFE_INTEGER]) {
      expect(() => duckdb.get_config_flag(index)).toThrowError(
        /^Config option not found$/,
      );
    }
  });
  test('create, set, and destroy', () => {
    const config = duckdb.create_config();
    expect(config).toBeTruthy();
    duckdb.set_config(config, 'custom_user_agent', 'my_user_agent');
  });
  test('default duckdb_api without explicit config', async () => {
    const db = await duckdb.open();
    try {
      const connection = await duckdb.connect(db);
      try {
        const result = await duckdb.query(
          connection,
          `select current_setting('duckdb_api') as duckdb_api`,
        );
        await expectResult(result, {
          chunkCount: 1,
          rowCount: 1,
          columns: [
            {
              name: 'duckdb_api',
              logicalType: { typeId: duckdb.Type.VARCHAR },
            },
          ],
          chunks: [
            { rowCount: 1, vectors: [data(16, [true], ['node-neo-bindings'])] },
          ],
        });
      } finally {
        duckdb.disconnect_sync(connection);
      }
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('default duckdb_api with explicit config', async () => {
    const config = duckdb.create_config();
    const db = await duckdb.open(undefined, config);
    try {
      const connection = await duckdb.connect(db);
      try {
        const result = await duckdb.query(
          connection,
          `select current_setting('duckdb_api') as duckdb_api`,
        );
        await expectResult(result, {
          chunkCount: 1,
          rowCount: 1,
          columns: [
            {
              name: 'duckdb_api',
              logicalType: { typeId: duckdb.Type.VARCHAR },
            },
          ],
          chunks: [
            { rowCount: 1, vectors: [data(16, [true], ['node-neo-bindings'])] },
          ],
        });
      } finally {
        duckdb.disconnect_sync(connection);
      }
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('overriding duckdb_api', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'duckdb_api', 'custom-duckdb-api');
    const db = await duckdb.open(undefined, config);
    try {
      const connection = await duckdb.connect(db);
      try {
        const result = await duckdb.query(
          connection,
          `select current_setting('duckdb_api') as duckdb_api`,
        );
        await expectResult(result, {
          chunkCount: 1,
          rowCount: 1,
          columns: [
            {
              name: 'duckdb_api',
              logicalType: { typeId: duckdb.Type.VARCHAR },
            },
          ],
          chunks: [
            { rowCount: 1, vectors: [data(16, [true], ['custom-duckdb-api'])] },
          ],
        });
      } finally {
        duckdb.disconnect_sync(connection);
      }
    } finally {
      duckdb.close_sync(db);
    }
  });
  test('options are applied in the order they were set', async () => {
    const config = duckdb.create_config();
    // Each custom_user_agent is appended; for other options the last one counts.
    duckdb.set_config(config, 'custom_user_agent', 'a');
    duckdb.set_config(config, 'threads', '3');
    duckdb.set_config(config, 'custom_user_agent', 'b');
    duckdb.set_config(config, 'threads', '2');
    duckdb.set_config(config, 'custom_user_agent', 'a');
    expect(await openAndGet(config, 'custom_user_agent', 'threads')).toEqual([
      'a b a',
      '2',
    ]);
  });
  test('an option that depends on an earlier one', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'temp_directory', 'first');
    duckdb.set_config(config, 'enable_external_access', 'false');
    // Refused only while external access is disabled.
    expect(() =>
      duckdb.set_config(config, 'temp_directory', 'second'),
    ).toThrowError(/^Failed to set config$/);
    duckdb.set_config(config, 'enable_external_access', 'true');
    expect(
      await openAndGet(config, 'temp_directory', 'enable_external_access'),
    ).toEqual(['first', 'true']);
  });
  test('a refused option', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'threads', '2');
    for (const value of ['abc', '0']) {
      expect(() => duckdb.set_config(config, 'threads', value)).toThrowError(
        /^Failed to set config$/,
      );
    }
    // The config is still usable, with the option's earlier value.
    expect(await openAndGet(config, 'threads')).toEqual(['2']);
  });
  test('an unknown option', async () => {
    const config = duckdb.create_config();
    // It could belong to an extension, so it's only refused by the open.
    duckdb.set_config(config, 'no_such_option', 'x');
    await expect(duckdb.open(':memory:', config)).rejects.toThrowError(
      /The following options were not recognized: no_such_option/,
    );
  });
  test('every open with a config gets all of its options', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'allow_persistent_secrets', 'false');
    duckdb.set_config(config, 'secret_directory', 'my_secrets');
    for (let i = 0; i < 3; i++) {
      expect(
        await openAndGet(config, 'allow_persistent_secrets', 'secret_directory'),
      ).toEqual(['false', 'my_secrets']);
    }
  });
  test('setting options after an open', async () => {
    const config = duckdb.create_config();
    duckdb.set_config(config, 'threads', '2');
    duckdb.close_sync(await duckdb.open(':memory:', config));
    duckdb.set_config(config, 'threads', '3');
    duckdb.set_config(config, 'secret_directory', 'my_secrets');
    expect(await openAndGet(config, 'threads', 'secret_directory')).toEqual([
      '3',
      'my_secrets',
    ]);
  });
});
