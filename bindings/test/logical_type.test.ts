import duckdb from '@duckdb/node-bindings';
import { expect, suite, test } from 'vitest';
import { withConnection } from './utils/withConnection';

suite('logical_type', () => {
  test('create, get id, get/set alias, and destroy', () => {
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    expect(duckdb.get_type_id(int_type)).toBe(duckdb.Type.INTEGER);
    expect(duckdb.logical_type_get_alias(int_type)).toBeNull();
    duckdb.logical_type_set_alias(int_type, 'my_logical_type');
    expect(duckdb.logical_type_get_alias(int_type)).toBe('my_logical_type');
  });
  test('create VARIANT', () => {
    const variant_type = duckdb.create_logical_type(duckdb.Type.VARIANT);
    expect(duckdb.get_type_id(variant_type)).toBe(duckdb.Type.VARIANT);
    expect(duckdb.struct_type_child_count(variant_type)).toBe(4);
    const vector = duckdb.create_vector(variant_type, 1);
    expect(duckdb.get_type_id(duckdb.vector_get_column_type(vector))).toBe(
      duckdb.Type.VARIANT
    );
    const list_type = duckdb.create_list_type(variant_type);
    const chunk = duckdb.create_data_chunk([variant_type, list_type]);
    expect(duckdb.data_chunk_get_column_count(chunk)).toBe(2);
  });
  test('array', () => {
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const array_type = duckdb.create_array_type(int_type, 3);
    expect(duckdb.get_type_id(array_type)).toBe(duckdb.Type.ARRAY);
    expect(duckdb.logical_type_get_alias(array_type)).toBeNull();
    expect(duckdb.array_type_array_size(array_type)).toBe(3);
    const child_type = duckdb.array_type_child_type(array_type);
    expect(duckdb.get_type_id(child_type)).toBe(duckdb.Type.INTEGER);
  });
  test('decimal (SMALLINT)', () => {
    const decimal_type = duckdb.create_decimal_type(4, 1);
    expect(duckdb.get_type_id(decimal_type)).toBe(duckdb.Type.DECIMAL);
    expect(duckdb.logical_type_get_alias(decimal_type)).toBeNull();
    expect(duckdb.decimal_width(decimal_type)).toBe(4);
    expect(duckdb.decimal_scale(decimal_type)).toBe(1);
    expect(duckdb.decimal_internal_type(decimal_type)).toBe(duckdb.Type.SMALLINT);
  });
  test('decimal (INTEGER)', () => {
    const decimal_type = duckdb.create_decimal_type(9, 4);
    expect(duckdb.get_type_id(decimal_type)).toBe(duckdb.Type.DECIMAL);
    expect(duckdb.logical_type_get_alias(decimal_type)).toBeNull();
    expect(duckdb.decimal_width(decimal_type)).toBe(9);
    expect(duckdb.decimal_scale(decimal_type)).toBe(4);
    expect(duckdb.decimal_internal_type(decimal_type)).toBe(duckdb.Type.INTEGER);
  });
  test('decimal (BIGINT)', () => {
    const decimal_type = duckdb.create_decimal_type(18, 6);
    expect(duckdb.get_type_id(decimal_type)).toBe(duckdb.Type.DECIMAL);
    expect(duckdb.logical_type_get_alias(decimal_type)).toBeNull();
    expect(duckdb.decimal_width(decimal_type)).toBe(18);
    expect(duckdb.decimal_scale(decimal_type)).toBe(6);
    expect(duckdb.decimal_internal_type(decimal_type)).toBe(duckdb.Type.BIGINT);
  });
  test('decimal (HUGEINT)', () => {
    const decimal_type = duckdb.create_decimal_type(38, 10);
    expect(duckdb.get_type_id(decimal_type)).toBe(duckdb.Type.DECIMAL);
    expect(duckdb.logical_type_get_alias(decimal_type)).toBeNull();
    expect(duckdb.decimal_width(decimal_type)).toBe(38);
    expect(duckdb.decimal_scale(decimal_type)).toBe(10);
    expect(duckdb.decimal_internal_type(decimal_type)).toBe(duckdb.Type.HUGEINT);
  });
  test('enum (small)', () => {
    const enum_type = duckdb.create_enum_type(['DUCK_DUCK_ENUM', 'GOOSE']);
    expect(duckdb.get_type_id(enum_type)).toBe(duckdb.Type.ENUM);
    expect(duckdb.logical_type_get_alias(enum_type)).toBeNull();
    expect(duckdb.enum_internal_type(enum_type)).toBe(duckdb.Type.UTINYINT);
    expect(duckdb.enum_dictionary_size(enum_type)).toBe(2);
    expect(duckdb.enum_dictionary_value(enum_type, 0)).toBe('DUCK_DUCK_ENUM');
    expect(duckdb.enum_dictionary_value(enum_type, 1)).toBe('GOOSE');
  });
  test('enum (medium)', () => {
    const enum_type = duckdb.create_enum_type(Array.from({ length: 300 }).map((_, i) => `enum_${i}`));
    expect(duckdb.get_type_id(enum_type)).toBe(duckdb.Type.ENUM);
    expect(duckdb.logical_type_get_alias(enum_type)).toBeNull();
    expect(duckdb.enum_internal_type(enum_type)).toBe(duckdb.Type.USMALLINT);
    expect(duckdb.enum_dictionary_size(enum_type)).toBe(300);
    expect(duckdb.enum_dictionary_value(enum_type, 0)).toBe('enum_0');
    expect(duckdb.enum_dictionary_value(enum_type, 299)).toBe('enum_299');
  });
  test('enum (large)', () => {
    const enum_type = duckdb.create_enum_type(Array.from({ length: 70000 }).map((_, i) => `enum_${i}`));
    expect(duckdb.get_type_id(enum_type)).toBe(duckdb.Type.ENUM);
    expect(duckdb.logical_type_get_alias(enum_type)).toBeNull();
    expect(duckdb.enum_internal_type(enum_type)).toBe(duckdb.Type.UINTEGER);
    expect(duckdb.enum_dictionary_size(enum_type)).toBe(70000);
    expect(duckdb.enum_dictionary_value(enum_type, 0)).toBe('enum_0');
    expect(duckdb.enum_dictionary_value(enum_type, 69999)).toBe('enum_69999');
  });
  test('empty enum', () => {
    const enum_type = duckdb.create_enum_type([]);
    expect(duckdb.get_type_id(enum_type)).toBe(duckdb.Type.ENUM);
    expect(duckdb.logical_type_get_alias(enum_type)).toBeNull();
    expect(duckdb.enum_internal_type(enum_type)).toBe(duckdb.Type.UTINYINT);
    expect(duckdb.enum_dictionary_size(enum_type)).toBe(0);
  });
  test('list', () => {
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const list_type = duckdb.create_list_type(int_type);
    expect(duckdb.get_type_id(list_type)).toBe(duckdb.Type.LIST);
    expect(duckdb.logical_type_get_alias(list_type)).toBeNull();
    const child_type = duckdb.list_type_child_type(list_type);
    expect(duckdb.get_type_id(child_type)).toBe(duckdb.Type.INTEGER);
  });
  test('map', () => {
    const varchar_type = duckdb.create_logical_type(duckdb.Type.VARCHAR);
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const map_type = duckdb.create_map_type(varchar_type, int_type);
    expect(duckdb.get_type_id(map_type)).toBe(duckdb.Type.MAP);
    expect(duckdb.logical_type_get_alias(map_type)).toBeNull();
    const key_type = duckdb.map_type_key_type(map_type);
    expect(duckdb.get_type_id(key_type)).toBe(duckdb.Type.VARCHAR);
    const value_type = duckdb.map_type_value_type(map_type);
    expect(duckdb.get_type_id(value_type)).toBe(duckdb.Type.INTEGER);
  });
  test('struct', () => {
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    const varchar_type = duckdb.create_logical_type(duckdb.Type.VARCHAR);
    const struct_type = duckdb.create_struct_type([int_type, varchar_type], ['a', 'b']);
    expect(duckdb.get_type_id(struct_type)).toBe(duckdb.Type.STRUCT);
    expect(duckdb.logical_type_get_alias(struct_type)).toBeNull();
    expect(duckdb.struct_type_child_count(struct_type)).toBe(2);
    expect(duckdb.struct_type_child_name(struct_type, 0)).toBe('a');
    expect(duckdb.struct_type_child_name(struct_type, 1)).toBe('b');
    const member_type_0 = duckdb.struct_type_child_type(struct_type, 0);
    expect(duckdb.get_type_id(member_type_0)).toBe(duckdb.Type.INTEGER);
    const member_type_1 = duckdb.struct_type_child_type(struct_type, 1);
    expect(duckdb.get_type_id(member_type_1)).toBe(duckdb.Type.VARCHAR);
  });
  test('empty struct', () => {
    const struct_type = duckdb.create_struct_type([], []);
    expect(duckdb.get_type_id(struct_type)).toBe(duckdb.Type.STRUCT);
    expect(duckdb.logical_type_get_alias(struct_type)).toBeNull();
    expect(duckdb.struct_type_child_count(struct_type)).toBe(0);
  });
  test('union', () => {
    const varchar_type = duckdb.create_logical_type(duckdb.Type.VARCHAR);
    const smallint_type = duckdb.create_logical_type(duckdb.Type.SMALLINT);
    const union_type = duckdb.create_union_type([varchar_type, smallint_type], ['name', 'age']);
    expect(duckdb.get_type_id(union_type)).toBe(duckdb.Type.UNION);
    expect(duckdb.logical_type_get_alias(union_type)).toBeNull();
    expect(duckdb.union_type_member_count(union_type)).toBe(2);
    expect(duckdb.union_type_member_name(union_type, 0)).toBe('name');
    expect(duckdb.union_type_member_name(union_type, 1)).toBe('age');
    const member_type_0 = duckdb.union_type_member_type(union_type, 0);
    expect(duckdb.get_type_id(member_type_0)).toBe(duckdb.Type.VARCHAR);
    const member_type_1 = duckdb.union_type_member_type(union_type, 1);
    expect(duckdb.get_type_id(member_type_1)).toBe(duckdb.Type.SMALLINT);
  });
  test('empty union', () => {
    const union_type = duckdb.create_union_type([], []);
    expect(duckdb.get_type_id(union_type)).toBe(duckdb.Type.UNION);
    expect(duckdb.logical_type_get_alias(union_type)).toBeNull();
    expect(duckdb.union_type_member_count(union_type)).toBe(0);
  });
  test('geometry (no crs)', () => {
    const geometry_type = duckdb.create_logical_type(duckdb.Type.GEOMETRY);
    expect(duckdb.get_type_id(geometry_type)).toBe(duckdb.Type.GEOMETRY);
    expect(duckdb.geometry_type_get_crs(geometry_type)).toBeNull();
  });
  test('geometry (with crs)', async () => {
    await withConnection(async (connection) => {
      const result = await duckdb.query(
        connection,
        `SELECT 'POINT(1 2)'::GEOMETRY('GEOGCRS["x"]') AS g`,
      );
      const geometry_type = duckdb.column_logical_type(result, 0);
      expect(duckdb.get_type_id(geometry_type)).toBe(duckdb.Type.GEOMETRY);
      expect(duckdb.geometry_type_get_crs(geometry_type)).toBe('GEOGCRS["x"]');
    });
  });
  test('geometry_type_get_crs returns null for non-geometry types', () => {
    const int_type = duckdb.create_logical_type(duckdb.Type.INTEGER);
    expect(duckdb.geometry_type_get_crs(int_type)).toBeNull();
  });
  // DuckDB returns null for these; using that type would crash.
  suite('types DuckDB refuses', () => {
    const integer = () => duckdb.create_logical_type(duckdb.Type.INTEGER);
    test('array size', () => {
      for (const size of [0, 99999]) {
        const array_type = duckdb.create_array_type(integer(), size);
        expect(duckdb.get_type_id(array_type)).toBe(duckdb.Type.ARRAY);
        expect(duckdb.array_type_array_size(array_type)).toBe(size);
      }
      expect(() => duckdb.create_array_type(integer(), 100000)).toThrowError(
        'Failed to create ARRAY type of size 100000',
      );
      expect(() => duckdb.create_array_type(integer(), 2 ** 32 - 1)).toThrowError(
        'Failed to create ARRAY type of size 4294967295',
      );
    });
    test('decimal width and scale', () => {
      const decimal_type = duckdb.create_decimal_type(38, 38);
      expect(duckdb.decimal_width(decimal_type)).toBe(38);
      expect(duckdb.decimal_scale(decimal_type)).toBe(38);
      for (const [width, scale] of [[39, 0], [5, 6], [0, 0]]) {
        expect(() => duckdb.create_decimal_type(width, scale)).toThrowError(
          `Failed to create DECIMAL(${width},${scale}) type`,
        );
      }
    });
    test('duplicate enum values', () => {
      expect(() => duckdb.create_enum_type(['a', 'b', 'a'])).toThrowError(
        'Failed to create ENUM type. Its values may not be unique.',
      );
    });
  });
  // DuckDB returns null for these too.
  suite('accessors on the wrong type', () => {
    const integer = () => duckdb.create_logical_type(duckdb.Type.INTEGER);
    const list = () => duckdb.create_list_type(integer());
    const array = () => duckdb.create_array_type(integer(), 3);
    const map = () => duckdb.create_map_type(integer(), integer());
    test('list_type_child_type', () => {
      for (const type of [integer(), array()]) {
        expect(() => duckdb.list_type_child_type(type)).toThrowError(
          'Type is not a LIST or MAP',
        );
      }
      // A MAP is a LIST of key and value STRUCTs.
      const entry_type = duckdb.list_type_child_type(map());
      expect(duckdb.get_type_id(entry_type)).toBe(duckdb.Type.STRUCT);
      expect(duckdb.struct_type_child_count(entry_type)).toBe(2);
    });
    test('array_type_child_type', () => {
      for (const type of [integer(), list()]) {
        expect(() => duckdb.array_type_child_type(type)).toThrowError(
          'Type is not an ARRAY',
        );
      }
    });
    test('map_type_key_type and map_type_value_type', () => {
      for (const type of [integer(), list()]) {
        expect(() => duckdb.map_type_key_type(type)).toThrowError(
          'Type is not a MAP',
        );
        expect(() => duckdb.map_type_value_type(type)).toThrowError(
          'Type is not a MAP',
        );
      }
    });
    test('struct_type_child_type and union_type_member_type', () => {
      expect(() => duckdb.struct_type_child_type(integer(), 0)).toThrowError(
        'struct entry index 0 is out of range (count: 0)',
      );
      expect(() => duckdb.union_type_member_type(integer(), 0)).toThrowError(
        'union member index 0 is out of range (count: 0)',
      );
    });
  });
});
