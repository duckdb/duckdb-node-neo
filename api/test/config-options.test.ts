import { expect, suite, test } from 'vitest';
import {
  BIGINT,
  ConfigOptionScope,
  DuckDBConfigOption,
  DuckDBConnection,
  INTEGER,
  VARCHAR,
} from '../src';
import { withConnection } from './util/testHelpers';

async function getSetting(connection: DuckDBConnection, name: string) {
  const reader = await connection.runAndReadAll(
    'SELECT value, input_type, scope, description FROM duckdb_settings() WHERE name = $name',
    { name },
  );
  return reader.getRowObjects();
}

suite('config options', () => {
  test('register a varchar option with an explicit type and read it back', async () => {
    await withConnection(async (connection) => {
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_string_option',
          type: VARCHAR,
          defaultValue: 'default_string',
          description: 'A string option for the test',
        }),
      );

      // Until it is set, the value is the default from the database's config.
      const context = connection.clientContext;
      expect(context.getConfigOption('test_string_option')).toEqual({
        value: 'default_string',
        scope: ConfigOptionScope.GLOBAL,
      });

      // A plain SET uses the option's default scope, SESSION here.
      await connection.run("SET test_string_option = 'new_value'");
      expect(context.getConfigOption('test_string_option')).toEqual({
        value: 'new_value',
        scope: ConfigOptionScope.SESSION,
      });

      // duckdb_settings() reports a session value's scope as LOCAL.
      expect(await getSetting(connection, 'test_string_option')).toEqual([
        {
          value: 'new_value',
          input_type: 'VARCHAR',
          scope: 'LOCAL',
          description: 'A string option for the test',
        },
      ]);
    });
  });

  test('infer the type from the default value and set a global scope', async () => {
    await withConnection(async (connection) => {
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_integer_option',
          defaultValue: 42,
          defaultScope: ConfigOptionScope.GLOBAL,
        }),
      );

      const context = connection.clientContext;
      expect(context.getConfigOption('test_integer_option')).toEqual({
        value: 42,
        scope: ConfigOptionScope.GLOBAL,
      });

      // With a GLOBAL default scope, a plain SET changes the global value.
      await connection.run('SET test_integer_option = 43');
      expect(context.getConfigOption('test_integer_option')).toEqual({
        value: 43,
        scope: ConfigOptionScope.GLOBAL,
      });
      const [setting] = await getSetting(connection, 'test_integer_option');
      expect(setting).toMatchObject({
        value: '43',
        input_type: 'INTEGER',
        scope: 'GLOBAL',
      });
    });
  });

  test('create the default value with the type given to create', async () => {
    await withConnection(async (connection) => {
      // Inferred alone, a bigint would be a HUGEINT.
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_bigint_option',
          type: BIGINT,
          defaultValue: 5n,
        }),
      );
      expect(
        connection.getConfigOption('test_bigint_option')?.value,
      ).toBe(5n);
      const [setting] = await getSetting(connection, 'test_bigint_option');
      expect(setting).toMatchObject({ value: '5', input_type: 'BIGINT' });
    });
  });

  test('cast the default value to the type set before it', async () => {
    await withConnection(async (connection) => {
      const option = new DuckDBConfigOption();
      option.setName('test_cast_option');
      option.setType(INTEGER);
      option.setDefaultValue('7');
      connection.registerConfigOption(option);

      expect(
        connection.getConfigOption('test_cast_option')?.value,
      ).toBe(7);
      const [setting] = await getSetting(connection, 'test_cast_option');
      expect(setting).toMatchObject({ value: '7', input_type: 'INTEGER' });
    });
  });

  test('refuse a default value that cannot be cast to the type set before it', async () => {
    await withConnection(async (connection) => {
      const option = new DuckDBConfigOption();
      option.setName('test_uncastable_option');
      option.setType(INTEGER);
      expect(() => option.setDefaultValue('seven')).toThrow(
        /cannot be cast to the option's type/,
      );

      // The option is still usable with a default that does cast.
      option.setDefaultValue('7');
      connection.registerConfigOption(option);
      expect(
        connection.getConfigOption('test_uncastable_option')
          ?.value,
      ).toBe(7);
    });
  });

  test('leave the default value in its own type when the type is set after it', async () => {
    await withConnection(async (connection) => {
      const option = new DuckDBConfigOption();
      option.setName('test_late_type_option');
      option.setDefaultValue('7');
      option.setType(INTEGER);
      connection.registerConfigOption(option);

      // The default was set before the type, so it was never cast.
      const context = connection.clientContext;
      expect(context.getConfigOption('test_late_type_option')?.value).toBe(
        '7',
      );

      // SET uses the option's type.
      await connection.run('SET test_late_type_option = 8');
      expect(context.getConfigOption('test_late_type_option')?.value).toBe(8);
      const [setting] = await getSetting(connection, 'test_late_type_option');
      expect(setting).toMatchObject({
        value: '8',
        input_type: 'INTEGER',
        scope: 'LOCAL',
      });
      await expect(
        connection.run("SET test_late_type_option = 'nine'"),
      ).rejects.toThrow(/Could not convert/);
    });
  });

  test('keep the type on a reused option', async () => {
    await withConnection(async (connection) => {
      const option = DuckDBConfigOption.create({
        name: 'test_text_option',
        type: VARCHAR,
        defaultValue: 'text',
      });
      connection.registerConfigOption(option);

      // The option still carries VARCHAR, so the second default is cast to it.
      option.setName('test_reused_option');
      option.setDefaultValue(42);
      connection.registerConfigOption(option);
      const [setting] = await getSetting(connection, 'test_reused_option');
      expect(setting).toMatchObject({
        value: '42',
        input_type: 'VARCHAR',
        scope: 'GLOBAL',
      });
    });
  });

  test('accept a built-in name, which SET and reads then treat differently', async () => {
    await withConnection(async (connection) => {
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'threads',
          type: BIGINT,
          defaultValue: 99n,
        }),
      );
      await connection.run('SET threads = 3');

      // duckdb_settings() lists both, and SET changed the built-in one.
      const settings = await connection.runAndReadAll(
        "SELECT value FROM duckdb_settings() WHERE name = 'threads' ORDER BY value",
      );
      expect(settings.getRows()).toEqual([['3'], ['99']]);

      // Reads return the new option.
      expect(connection.getConfigOption('threads')?.value).toBe(
        99n,
      );
      const current = await connection.runAndReadAll(
        "SELECT current_setting('threads')::BIGINT AS threads",
      );
      expect(current.getRows()).toEqual([[99n]]);
    });
  });

  test('read through the connection or its client context', async () => {
    await withConnection(async (connection) => {
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_wrapper_option',
          defaultValue: 'value',
        }),
      );
      const expected = { value: 'value', scope: ConfigOptionScope.GLOBAL };
      expect(connection.getConfigOption('test_wrapper_option')).toEqual(
        expected,
      );
      expect(
        connection.clientContext.getConfigOption('test_wrapper_option'),
      ).toEqual(expected);
      expect(connection.getConfigOption('no_such_setting')).toBeNull();
    });
  });

  test('a null default needs the type set first and reads as null until set', async () => {
    await withConnection(async (connection) => {
      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_null_option',
          type: INTEGER,
          defaultValue: null,
        }),
      );
      // DuckDB treats a NULL default like a missing setting.
      expect(connection.getConfigOption('test_null_option')).toBeNull();
      await connection.run('SET test_null_option = 5');
      expect(connection.getConfigOption('test_null_option')).toEqual({
        value: 5,
        scope: ConfigOptionScope.SESSION,
      });
      // A value SET to NULL reads normally.
      await connection.run('SET test_null_option = NULL');
      expect(connection.getConfigOption('test_null_option')).toEqual({
        value: null,
        scope: ConfigOptionScope.SESSION,
      });

      // Without the option's type, a null default makes the type NULL, even
      // when the value's type is given.
      const untyped = new DuckDBConfigOption();
      untyped.setName('test_null_untyped_option');
      untyped.setDefaultValue(null, INTEGER);
      connection.registerConfigOption(untyped);
      await expect(
        connection.run('SET test_null_untyped_option = 5'),
      ).rejects.toThrow(/Failed to cast value/);
    });
  });

  test('read a built-in setting and get null for an unknown name', async () => {
    await withConnection(async (connection) => {
      await connection.run('SET threads = 2');
      const threads = connection.getConfigOption('threads');
      expect(threads).not.toBeNull();
      expect(threads!.value).toBe(2n);
      expect(threads!.scope).not.toBe(ConfigOptionScope.INVALID);
      expect(
        connection.getConfigOption('no_such_setting'),
      ).toBeNull();
    });
  });

  test('refuse an option without a name, without a type, or with a name already registered', async () => {
    await withConnection(async (connection) => {
      const failure = /Failed to register config option/;

      const unnamed = new DuckDBConfigOption();
      unnamed.setDefaultValue('x');
      expect(() => connection.registerConfigOption(unnamed)).toThrow(failure);

      const untyped = DuckDBConfigOption.create({
        name: 'test_untyped_option',
      });
      expect(() => connection.registerConfigOption(untyped)).toThrow(failure);

      connection.registerConfigOption(
        DuckDBConfigOption.create({
          name: 'test_taken_option',
          defaultValue: 1,
        }),
      );
      const taken = DuckDBConfigOption.create({
        name: 'test_taken_option',
        defaultValue: 2,
      });
      expect(() => connection.registerConfigOption(taken)).toThrow(failure);

      // A refused option is still usable once it is complete.
      untyped.setDefaultValue('now typed');
      connection.registerConfigOption(untyped);
      expect(
        connection.getConfigOption('test_untyped_option')?.value,
      ).toBe('now typed');
    });
  });

  test('registering copies the option, so one option can define two settings', async () => {
    await withConnection(async (connection) => {
      const option = DuckDBConfigOption.create({
        name: 'test_first_option',
        defaultValue: 'first',
      });
      connection.registerConfigOption(option);
      option.setName('test_second_option');
      option.setDefaultValue('second');
      connection.registerConfigOption(option);

      const context = connection.clientContext;
      expect(context.getConfigOption('test_first_option')?.value).toBe(
        'first',
      );
      expect(context.getConfigOption('test_second_option')?.value).toBe(
        'second',
      );
    });
  });

  test('reject an invalid default scope', () => {
    const option = new DuckDBConfigOption();
    expect(() => option.setDefaultScope(ConfigOptionScope.INVALID)).toThrow(
      RangeError,
    );
    expect(() => option.setDefaultScope(4 as ConfigOptionScope)).toThrow(
      RangeError,
    );
    expect(() =>
      DuckDBConfigOption.create({
        name: 'test_invalid_scope_option',
        defaultScope: ConfigOptionScope.INVALID,
      }),
    ).toThrow(RangeError);
  });
});
