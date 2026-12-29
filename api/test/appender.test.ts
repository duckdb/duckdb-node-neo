import { assert, beforeAll, describe, test } from 'vitest';
import {
  ARRAY,
  BLOB,
  BOOLEAN,
  DuckDBArrayVector,
  DuckDBBigIntVector,
  DuckDBBigNumVector,
  DuckDBBitVector,
  DuckDBBlobVector,
  DuckDBBooleanVector,
  DuckDBDataChunk,
  DuckDBDateVector,
  DuckDBDecimal128Vector,
  DuckDBDecimal16Vector,
  DuckDBDecimal32Vector,
  DuckDBDecimal64Vector,
  DuckDBDoubleVector,
  DuckDBEnum16Vector,
  DuckDBEnum32Vector,
  DuckDBEnum8Vector,
  DuckDBFloatVector,
  DuckDBGeometryValue,
  DuckDBGeometryVector,
  DuckDBHugeIntVector,
  DuckDBIntegerVector,
  DuckDBIntervalVector,
  DuckDBListVector,
  DuckDBMapVector,
  DuckDBSmallIntVector,
  DuckDBStructVector,
  DuckDBTimeNSVector,
  DuckDBTimeTZVector,
  DuckDBTimeVector,
  DuckDBTimestampMillisecondsVector,
  DuckDBTimestampNanosecondsVector,
  DuckDBTimestampSecondsVector,
  DuckDBTimestampTZNanosecondsVector,
  DuckDBTimestampTZVector,
  DuckDBTimestampVector,
  DuckDBTinyIntVector,
  DuckDBType,
  DuckDBUBigIntVector,
  DuckDBUHugeIntVector,
  DuckDBUIntegerVector,
  DuckDBUSmallIntVector,
  DuckDBUTinyIntVector,
  DuckDBUUIDVector,
  DuckDBUnionVector,
  DuckDBValue,
  DuckDBVarCharVector,
  INTEGER,
  LIST,
  MAP,
  SMALLINT,
  STRUCT,
  TINYINT,
  VARCHAR,
  arrayValue,
  blobValue,
  geometryValue,
  listValue,
  mapValue,
  structValue,
  version,
} from '../src';
import {
  createTestAllTypesColumnNameAndTypeObjects,
  createTestAllTypesColumnTypes,
  createTestAllTypesColumns,
} from './util/testAllTypes';
import {
  assertColumns,
  assertValues,
  setDefaultTimezone,
  withConnection,
} from './util/testHelpers';

describe('appender', () => {
  beforeAll(setDefaultTimezone);

  test('data chunk max rows', () => {
    try {
      DuckDBDataChunk.create([INTEGER], 2049);
      assert.fail('should throw');
    } catch (err) {
      assert.deepEqual(
        err,
        new Error('A data chunk cannot have more than 2048 rows'),
      );
    }
  });
  test('write integer vector', () => {
    const chunk = DuckDBDataChunk.create([INTEGER], 3);
    const vector = chunk.getColumnVector(0) as DuckDBIntegerVector;
    assert.equal(vector.itemCount, 3);
    vector.setItem(0, 42);
    vector.setItem(1, 12345);
    vector.setItem(2, 67890);
    assert.equal(vector.getItem(0), 42);
    assert.equal(vector.getItem(1), 12345);
    assert.equal(vector.getItem(2), 67890);
  });
  test('write integer vector with nulls', () => {
    const chunk = DuckDBDataChunk.create([INTEGER], 3);
    const vector = chunk.getColumnVector(0) as DuckDBIntegerVector;
    assert.equal(vector.itemCount, 3);
    vector.setItem(0, 42);
    vector.setItem(1, 12345);
    vector.setItem(2, null);
    assert.equal(vector.getItem(0), 42);
    assert.equal(vector.getItem(1), 12345);
    assert.equal(vector.getItem(2), null);
  });
  test('write list vector', () => {
    const chunk = DuckDBDataChunk.create([LIST(INTEGER)], 3);
    const vector = chunk.getColumnVector(0) as DuckDBListVector;
    assert.equal(vector.itemCount, 3);
    vector.setItem(0, listValue([10, 11, 12]));
    vector.setItem(1, listValue([20, 21, 22]));
    vector.setItem(2, null);
    assert.deepEqual(vector.getItem(0), listValue([10, 11, 12]));
    assert.deepEqual(vector.getItem(1), listValue([20, 21, 22]));
    assert.equal(vector.getItem(2), null);
  });
  test('create and append data chunk', async () => {
    await withConnection(async (connection) => {
      const values = [42, 12345, null];

      const chunk = DuckDBDataChunk.create([INTEGER], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 int)');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBIntegerVector, values);
      }
    });
  });
  test('create and append data chunk, delayed flush', async () => {
    await withConnection(async (connection) => {
      const baselineValues = [10, 11, 12];
      const targetValues = [42, 12345, null];

      const chunk = DuckDBDataChunk.create([INTEGER], targetValues.length);
      const vector = chunk.getColumnVector(0) as DuckDBIntegerVector;

      // First, set the values to something known as a baseline.
      for (let i = 0; i < baselineValues.length; i++) {
        vector.setItem(i, baselineValues[i]);
      }
      vector.flush();

      // Then, set the values to our target, but don't flush (yet).
      for (let i = 0; i < targetValues.length; i++) {
        vector.setItem(i, targetValues[i]);
      }

      await connection.run('create table target1(col0 int)');
      const appender1 = await connection.createAppender('target1');
      appender1.appendDataChunk(chunk);
      appender1.flushSync();

      const result1 = await connection.run('from target1');
      const result1Chunk = await result1.fetchChunk();
      assert.isDefined(result1Chunk);
      if (result1Chunk) {
        assert.equal(result1Chunk.columnCount, 1);
        assert.equal(result1Chunk.rowCount, targetValues.length);
        assertValues(result1Chunk, 0, DuckDBIntegerVector, baselineValues);
      }

      // now flush
      vector.flush();

      await connection.run('create table target2(col0 int)');
      const appender2 = await connection.createAppender('target2');
      appender2.appendDataChunk(chunk);
      appender2.flushSync();

      const result2 = await connection.run('from target2');
      const result2Chunk = await result2.fetchChunk();
      assert.isDefined(result2Chunk);
      if (result2Chunk) {
        assert.equal(result2Chunk.columnCount, 1);
        assert.equal(result2Chunk.rowCount, 3);
        assertValues(result2Chunk, 0, DuckDBIntegerVector, targetValues);
      }
    });
  });
  test('create and append data chunk with varchars', async () => {
    await withConnection(async (connection) => {
      const values = ['xyz', 'abcdefghijkl', 'ABCDEFGHIJKLM', null];

      const chunk = DuckDBDataChunk.create([VARCHAR], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 varchar)');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBVarCharVector, values);
      }
    });
  });
  test('create and append data chunk with blobs', async () => {
    await withConnection(async (connection) => {
      const values = [
        blobValue(new Uint8Array([0xab, 0xcd, 0xef])),
        blobValue(
          new Uint8Array([
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b,
            0x0c,
          ]),
        ),
        blobValue(
          new Uint8Array([
            0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b,
            0x1c, 0x1d,
          ]),
        ),
        null,
      ];
      const chunk = DuckDBDataChunk.create([BLOB], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 blob)');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBBlobVector, values);
      }
    });
  });
  test('create and append data chunk with lists', async () => {
    await withConnection(async (connection) => {
      const values = [
        listValue([10, 11, 12]),
        listValue([]),
        listValue([100, 200]),
        null,
      ];

      const chunk = DuckDBDataChunk.create([LIST(INTEGER)], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 integer[])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBListVector, values);
      }
    });
  });
  test('create and append data chunk, modify nested list vector', async () => {
    await withConnection(async (connection) => {
      const originalValues = [
        listValue([listValue([110, 111]), listValue([]), listValue([130])]),
        listValue([]),
        listValue([
          listValue([310, 311, 312]),
          listValue([320, 321]),
          listValue([330, 331, 332, 333]),
        ]),
      ];

      const chunk = DuckDBDataChunk.create(
        [LIST(LIST(INTEGER))],
        originalValues.length,
      );
      chunk.setColumnValues(0, originalValues);

      const outerListVector = chunk.getColumnVector(0) as DuckDBListVector;
      const innerListVector = outerListVector.getItemVector(
        2,
      ) as DuckDBListVector;
      innerListVector.setItem(1, listValue([350, 351, 352, 353, 354]));
      innerListVector.flush();

      const modifiedValues = [...originalValues];
      modifiedValues[2] = listValue([
        listValue([310, 311, 312]),
        listValue([350, 351, 352, 353, 354]),
        listValue([330, 331, 332, 333]),
      ]);

      await connection.run('create table target(col0 integer[][])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, modifiedValues.length);
        assertValues(resultChunk, 0, DuckDBListVector, modifiedValues);
      }
    });
  });
  test('create and append data chunk with lists of integers exceeding child vector capacity', async () => {
    await withConnection(async (connection) => {
      // The child vector of a list starts with a capacity of only
      // STANDARD_VECTOR_SIZE (2048), so lists totaling more child elements
      // than that require growing its capacity before writing them.
      const listLength = 1000;
      const values = [
        ...Array.from({ length: 4 }, (_, listIndex) =>
          listValue(
            Array.from(
              { length: listLength },
              (_, itemIndex) => listIndex * listLength + itemIndex,
            ),
          ),
        ),
        null,
      ];

      const chunk = DuckDBDataChunk.create([LIST(INTEGER)], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 integer[])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBListVector, values);
      }
    });
  });
  test('create and append data chunk with lists of varchars exceeding child vector capacity', async () => {
    await withConnection(async (connection) => {
      const listLength = 1000;
      const values = [
        ...Array.from({ length: 4 }, (_, listIndex) =>
          listValue(
            Array.from(
              { length: listLength },
              // long enough to be stored out-of-line
              (_, itemIndex) => `str_${listIndex * listLength + itemIndex}_xyz`,
            ),
          ),
        ),
        null,
      ];

      const chunk = DuckDBDataChunk.create([LIST(VARCHAR)], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 varchar[])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBListVector, values);
      }
    });
  });
  test('create and append data chunk with nested lists exceeding child vector capacity', async () => {
    await withConnection(async (connection) => {
      // 4 * 50 = 200 inner lists (within the outer child vector's initial
      // capacity), but 4 * 50 * 50 = 10000 integers (well beyond the inner
      // child vector's initial capacity).
      const outerListLength = 50;
      const innerListLength = 50;
      const values = [
        ...Array.from({ length: 4 }, (_, outerIndex) =>
          listValue(
            Array.from({ length: outerListLength }, (_, innerIndex) =>
              listValue(
                Array.from(
                  { length: innerListLength },
                  (_, itemIndex) =>
                    (outerIndex * outerListLength + innerIndex) *
                      innerListLength +
                    itemIndex,
                ),
              ),
            ),
          ),
        ),
        null,
      ];

      const chunk = DuckDBDataChunk.create(
        [LIST(LIST(INTEGER))],
        values.length,
      );
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 integer[][])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBListVector, values);
      }
    });
  });
  test('create and append data chunk with maps exceeding child vector capacity', async () => {
    await withConnection(async (connection) => {
      const entryCount = 1000;
      const values = [
        ...Array.from({ length: 4 }, (_, mapIndex) =>
          mapValue(
            Array.from({ length: entryCount }, (_, entryIndex) => {
              const n = mapIndex * entryCount + entryIndex;
              return { key: `key_${n}_xyz`, value: n };
            }),
          ),
        ),
        null,
      ];

      const chunk = DuckDBDataChunk.create(
        [MAP(VARCHAR, INTEGER)],
        values.length,
      );
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 map(varchar, integer))');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBMapVector, values);
      }
    });
  });
  test('create and append data chunk with arrays of integers', async () => {
    await withConnection(async (connection) => {
      const values = [
        arrayValue([10, 11, 12]),
        arrayValue([20, 21, 22]),
        arrayValue([30, 31, 32]),
        null,
      ];

      const chunk = DuckDBDataChunk.create([ARRAY(INTEGER, 3)], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 integer[3])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBArrayVector, values);
      }
    });
  });
  test('create and append data chunk with arrays of varchars', async () => {
    await withConnection(async (connection) => {
      const values = [
        arrayValue(['a', 'b', 'c']),
        arrayValue(['d', 'e', 'f']),
        arrayValue(['g', 'h', 'i']),
        null,
      ];

      const chunk = DuckDBDataChunk.create([ARRAY(VARCHAR, 3)], values.length);
      chunk.setColumnValues(0, values);

      await connection.run('create table target(col0 varchar[3])');
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBArrayVector, values);
      }
    });
  });
  test('create and append data chunk with structs', async () => {
    await withConnection(async (connection) => {
      const values = [
        structValue({ 'num': 10, 'str': 'xyz' }),
        structValue({ 'num': 11, 'str': 'abcdefghijkl' }),
        structValue({ 'num': 12, 'str': 'ABCDEFGHIJKLM' }),
        null,
      ];

      const chunk = DuckDBDataChunk.create(
        [STRUCT({ 'num': INTEGER, 'str': VARCHAR })],
        values.length,
      );
      chunk.setColumnValues(0, values);

      await connection.run(
        'create table target(col0 struct(num integer, str varchar))',
      );
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, values.length);
        assertValues(resultChunk, 0, DuckDBStructVector, values);
      }
    });
  });
  test('create and append data chunk with rows', async () => {
    await withConnection(async (connection) => {
      const types: DuckDBType[] = [BOOLEAN, TINYINT, SMALLINT, INTEGER];
      const columnData: DuckDBValue[][] = [
        [false, true, null],
        [TINYINT.min, TINYINT.max, null],
        [SMALLINT.min, SMALLINT.max, null],
        [INTEGER.min, INTEGER.max, null],
      ];
      const rows: DuckDBValue[][] = [
        [false, TINYINT.min, SMALLINT.min, INTEGER.min],
        [true, TINYINT.max, SMALLINT.max, INTEGER.max],
        [null, null, null, null],
      ];

      const chunk = DuckDBDataChunk.create(types);
      chunk.setRows(rows);

      await connection.run(
        'create table target(\
          bool boolean,\
          tinyint tinyint,\
          smallint smallint,\
          int integer\
        )',
      );
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.strictEqual(resultChunk.columnCount, types.length);
        assert.strictEqual(resultChunk.rowCount, 3);
        assertValues(resultChunk, 0, DuckDBBooleanVector, columnData[0]);
        assertValues(resultChunk, 1, DuckDBTinyIntVector, columnData[1]);
        assertValues(resultChunk, 2, DuckDBSmallIntVector, columnData[2]);
        assertValues(resultChunk, 3, DuckDBIntegerVector, columnData[3]);
      }
    });
  });
  test('create and append data chunk with all types', async () => {
    await withConnection(async (connection) => {
      const types = createTestAllTypesColumnTypes();
      const columns = createTestAllTypesColumns();

      const chunk = DuckDBDataChunk.create(types);
      chunk.setColumns(columns);

      await connection.run(
        'create table target as from test_all_types(use_large_enum=true) limit 0',
      );
      const appender = await connection.createAppender('target');
      appender.appendDataChunk(chunk);
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.strictEqual(resultChunk.columnCount, columns.length);
        assert.strictEqual(resultChunk.rowCount, 3);
        assertValues(resultChunk, 0, DuckDBBooleanVector, columns[0]);
        assertValues(resultChunk, 1, DuckDBTinyIntVector, columns[1]);
        assertValues(resultChunk, 2, DuckDBSmallIntVector, columns[2]);
        assertValues(resultChunk, 3, DuckDBIntegerVector, columns[3]);
        assertValues(resultChunk, 4, DuckDBBigIntVector, columns[4]);
        assertValues(resultChunk, 5, DuckDBHugeIntVector, columns[5]);
        assertValues(resultChunk, 6, DuckDBUHugeIntVector, columns[6]);
        assertValues(resultChunk, 7, DuckDBUTinyIntVector, columns[7]);
        assertValues(resultChunk, 8, DuckDBUSmallIntVector, columns[8]);
        assertValues(resultChunk, 9, DuckDBUIntegerVector, columns[9]);
        assertValues(resultChunk, 10, DuckDBUBigIntVector, columns[10]);
        assertValues(resultChunk, 11, DuckDBBigNumVector, columns[11]);
        assertValues(resultChunk, 12, DuckDBDateVector, columns[12]);
        assertValues(resultChunk, 13, DuckDBTimeVector, columns[13]);
        assertValues(resultChunk, 14, DuckDBTimestampVector, columns[14]);
        assertValues(
          resultChunk,
          15,
          DuckDBTimestampSecondsVector,
          columns[15],
        );
        assertValues(
          resultChunk,
          16,
          DuckDBTimestampMillisecondsVector,
          columns[16],
        );
        assertValues(
          resultChunk,
          17,
          DuckDBTimestampNanosecondsVector,
          columns[17],
        );
        assertValues(resultChunk, 18, DuckDBTimeTZVector, columns[18]);
        assertValues(resultChunk, 19, DuckDBTimestampTZVector, columns[19]);
        assertValues(
          resultChunk,
          20,
          DuckDBTimestampTZNanosecondsVector,
          columns[20],
        );
        assertValues(resultChunk, 21, DuckDBFloatVector, columns[21]);
        assertValues(resultChunk, 22, DuckDBDoubleVector, columns[22]);
        assertValues(resultChunk, 23, DuckDBDecimal16Vector, columns[23]);
        assertValues(resultChunk, 24, DuckDBDecimal32Vector, columns[24]);
        assertValues(resultChunk, 25, DuckDBDecimal64Vector, columns[25]);
        assertValues(resultChunk, 26, DuckDBDecimal128Vector, columns[26]);
        assertValues(resultChunk, 27, DuckDBUUIDVector, columns[27]);
        assertValues(resultChunk, 28, DuckDBIntervalVector, columns[28]);
        assertValues(resultChunk, 29, DuckDBVarCharVector, columns[29]);
        assertValues(resultChunk, 30, DuckDBBlobVector, columns[30]);
        assertValues(resultChunk, 31, DuckDBBitVector, columns[31]);
        assertValues(resultChunk, 32, DuckDBEnum8Vector, columns[32]);
        assertValues(resultChunk, 33, DuckDBEnum16Vector, columns[33]);
        assertValues(resultChunk, 34, DuckDBEnum32Vector, columns[34]);
        assertValues(resultChunk, 35, DuckDBListVector, columns[35]); // int_array
        assertValues(resultChunk, 36, DuckDBListVector, columns[36]); // double_array
        assertValues(resultChunk, 37, DuckDBListVector, columns[37]); // date_array
        assertValues(resultChunk, 38, DuckDBListVector, columns[38]); // timestamp_array
        assertValues(resultChunk, 39, DuckDBListVector, columns[39]); // timestamptz_array
        assertValues(resultChunk, 40, DuckDBListVector, columns[40]); // varchar_array
        assertValues(resultChunk, 41, DuckDBListVector, columns[41]); // nested_int_array
        assertValues(resultChunk, 42, DuckDBStructVector, columns[42]);
        assertValues(resultChunk, 43, DuckDBStructVector, columns[43]); // empty_struct
        assertValues(resultChunk, 44, DuckDBStructVector, columns[44]); // struct_of_arrays
        assertValues(resultChunk, 45, DuckDBListVector, columns[45]); // array_of_structs
        assertValues(resultChunk, 46, DuckDBMapVector, columns[46]);
        assertValues(resultChunk, 47, DuckDBUnionVector, columns[47]);
        assertValues(resultChunk, 48, DuckDBArrayVector, columns[48]); // fixed_int_array
        assertValues(resultChunk, 49, DuckDBArrayVector, columns[49]); // fixed_varchar_array
        assertValues(resultChunk, 50, DuckDBArrayVector, columns[50]); // fixed_nested_int_array
        assertValues(resultChunk, 51, DuckDBArrayVector, columns[51]); // fixed_nested_varchar_array
        assertValues(resultChunk, 52, DuckDBArrayVector, columns[52]); // fixed_struct_array
        assertValues(resultChunk, 53, DuckDBStructVector, columns[53]); // struct_of_fixed_array
        assertValues(resultChunk, 54, DuckDBArrayVector, columns[54]); // fixed_array_of_int_list
        assertValues(resultChunk, 55, DuckDBListVector, columns[55]); // list_of_fixed_int_array
        assertValues(resultChunk, 56, DuckDBTimeNSVector, columns[56]); // time_ns
        assertValues(resultChunk, 57, DuckDBGeometryVector, columns[57]); // geometry
      }
    });
  });
  test('flushing while the connection has an open result', async () => {
    // From DuckDB 2.0, an appender can't flush while its connection has an
    // unfinished streaming result, and the rows it was flushing are lost.
    const blocksConnection = Number(version().slice(1).split('.')[0]) >= 2;
    await withConnection(async (connection) => {
      await connection.run('create table target(i integer)');
      const appender = await connection.createAppender('target');
      const stream = await connection.stream('select n from range(100_000) t(n)');
      appender.appendInteger(1);
      appender.endRow();
      if (blocksConnection) {
        assert.throws(
          () => appender.flushSync(),
          /connection has an open result/,
        );
      } else {
        appender.flushSync();
      }
      stream.closeSync();
      appender.appendInteger(2);
      appender.endRow();
      appender.closeSync();
      const reader = await connection.runAndReadAll(
        'select i from target order by i',
      );
      assert.deepEqual(reader.getRows(), blocksConnection ? [[2]] : [[1], [2]]);
    });
  });
  test('clear discards unflushed rows and resets the appender', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table target(i integer)');
      const appender = await connection.createAppender('target');

      appender.appendInteger(11);
      appender.endRow();
      appender.flushSync();

      appender.appendInteger(22);
      appender.endRow();
      appender.appendInteger(33);
      appender.clear();

      appender.appendInteger(44);
      appender.endRow();
      appender.closeSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      const expectedValues: number[] = [11, 44];
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.equal(resultChunk.columnCount, 1);
        assert.equal(resultChunk.rowCount, 2);
        assertValues(resultChunk, 0, DuckDBIntegerVector, expectedValues);
      }
    });
  });
  test('append all types row-by-row', async () => {
    await withConnection(async (connection) => {
      const types = createTestAllTypesColumnTypes();
      const columns = createTestAllTypesColumns();

      await connection.run(
        'create table target as from test_all_types(use_large_enum=true) limit 0',
      );

      const appender = await connection.createAppender('target');
      for (let rowIndex = 0; rowIndex < columns[0].length; rowIndex++) {
        for (let columnIndex = 0; columnIndex < columns.length; columnIndex++) {
          const type = types[columnIndex];
          const value = columns[columnIndex][rowIndex];
          if (value === null) {
            appender.appendNull();
          } else {
            appender.appendValue(value, type);
          }
        }
        appender.endRow();
      }
      appender.flushSync();

      const result = await connection.run('from target');
      const resultChunk = await result.fetchChunk();
      assert.isDefined(resultChunk);
      if (resultChunk) {
        assert.strictEqual(resultChunk.columnCount, columns.length);
        assert.strictEqual(resultChunk.rowCount, 3);
        assertValues(resultChunk, 0, DuckDBBooleanVector, columns[0]);
        assertValues(resultChunk, 1, DuckDBTinyIntVector, columns[1]);
        assertValues(resultChunk, 2, DuckDBSmallIntVector, columns[2]);
        assertValues(resultChunk, 3, DuckDBIntegerVector, columns[3]);
        assertValues(resultChunk, 4, DuckDBBigIntVector, columns[4]);
        assertValues(resultChunk, 5, DuckDBHugeIntVector, columns[5]);
        assertValues(resultChunk, 6, DuckDBUHugeIntVector, columns[6]);
        assertValues(resultChunk, 7, DuckDBUTinyIntVector, columns[7]);
        assertValues(resultChunk, 8, DuckDBUSmallIntVector, columns[8]);
        assertValues(resultChunk, 9, DuckDBUIntegerVector, columns[9]);
        assertValues(resultChunk, 10, DuckDBUBigIntVector, columns[10]);
        assertValues(resultChunk, 11, DuckDBBigNumVector, columns[11]);
        assertValues(resultChunk, 12, DuckDBDateVector, columns[12]);
        assertValues(resultChunk, 13, DuckDBTimeVector, columns[13]);
        assertValues(resultChunk, 14, DuckDBTimestampVector, columns[14]);
        assertValues(
          resultChunk,
          15,
          DuckDBTimestampSecondsVector,
          columns[15],
        );
        assertValues(
          resultChunk,
          16,
          DuckDBTimestampMillisecondsVector,
          columns[16],
        );
        assertValues(
          resultChunk,
          17,
          DuckDBTimestampNanosecondsVector,
          columns[17],
        );
        assertValues(resultChunk, 18, DuckDBTimeTZVector, columns[18]);
        assertValues(resultChunk, 19, DuckDBTimestampTZVector, columns[19]);
        assertValues(
          resultChunk,
          20,
          DuckDBTimestampTZNanosecondsVector,
          columns[20],
        );
        assertValues(resultChunk, 21, DuckDBFloatVector, columns[21]);
        assertValues(resultChunk, 22, DuckDBDoubleVector, columns[22]);
        assertValues(resultChunk, 23, DuckDBDecimal16Vector, columns[23]);
        assertValues(resultChunk, 24, DuckDBDecimal32Vector, columns[24]);
        assertValues(resultChunk, 25, DuckDBDecimal64Vector, columns[25]);
        assertValues(resultChunk, 26, DuckDBDecimal128Vector, columns[26]);
        assertValues(resultChunk, 27, DuckDBUUIDVector, columns[27]);
        assertValues(resultChunk, 28, DuckDBIntervalVector, columns[28]);
        assertValues(resultChunk, 29, DuckDBVarCharVector, columns[29]);
        assertValues(resultChunk, 30, DuckDBBlobVector, columns[30]);
        assertValues(resultChunk, 31, DuckDBBitVector, columns[31]);
        assertValues(resultChunk, 32, DuckDBEnum8Vector, columns[32]);
        assertValues(resultChunk, 33, DuckDBEnum16Vector, columns[33]);
        assertValues(resultChunk, 34, DuckDBEnum32Vector, columns[34]);
        assertValues(resultChunk, 35, DuckDBListVector, columns[35]); // int_array
        assertValues(resultChunk, 36, DuckDBListVector, columns[36]); // double_array
        assertValues(resultChunk, 37, DuckDBListVector, columns[37]); // date_array
        assertValues(resultChunk, 38, DuckDBListVector, columns[38]); // timestamp_array
        assertValues(resultChunk, 39, DuckDBListVector, columns[39]); // timestamptz_array
        assertValues(resultChunk, 40, DuckDBListVector, columns[40]); // varchar_array
        assertValues(resultChunk, 41, DuckDBListVector, columns[41]); // nested_int_array
        assertValues(resultChunk, 42, DuckDBStructVector, columns[42]);
        assertValues(resultChunk, 43, DuckDBStructVector, columns[43]); // empty_struct
        assertValues(resultChunk, 44, DuckDBStructVector, columns[44]); // struct_of_arrays
        assertValues(resultChunk, 45, DuckDBListVector, columns[45]); // array_of_structs
        assertValues(resultChunk, 46, DuckDBMapVector, columns[46]);
        assertValues(resultChunk, 47, DuckDBUnionVector, columns[47]);
        assertValues(resultChunk, 48, DuckDBArrayVector, columns[48]); // fixed_int_array
        assertValues(resultChunk, 49, DuckDBArrayVector, columns[49]); // fixed_varchar_array
        assertValues(resultChunk, 50, DuckDBArrayVector, columns[50]); // fixed_nested_int_array
        assertValues(resultChunk, 51, DuckDBArrayVector, columns[51]); // fixed_nested_varchar_array
        assertValues(resultChunk, 52, DuckDBArrayVector, columns[52]); // fixed_struct_array
        assertValues(resultChunk, 53, DuckDBStructVector, columns[53]); // struct_of_fixed_array
        assertValues(resultChunk, 54, DuckDBArrayVector, columns[54]); // fixed_array_of_int_list
        assertValues(resultChunk, 55, DuckDBListVector, columns[55]); // list_of_fixed_int_array
        assertValues(resultChunk, 56, DuckDBTimeNSVector, columns[56]); // time_ns
        assertValues(resultChunk, 57, DuckDBGeometryVector, columns[57]); // geometry
      }
    });
  });
  test('append geometry', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table target(g GEOMETRY)');
      const point = await connection.runAndReadAll(
        `select 'POINT(1 2)'::GEOMETRY`,
      );
      const value = point.getRows()[0][0] as DuckDBGeometryValue;
      const appender = await connection.createAppender('target');
      appender.appendGeometry(value);
      appender.endRow();
      appender.appendValue(value);
      appender.endRow();
      appender.closeSync();
      const reader = await connection.runAndReadAll(
        'select ST_AsText(g) from target',
      );
      assert.deepEqual(reader.getRows(), [['POINT (1 2)'], ['POINT (1 2)']]);
    });
  });
  test('append geometry rejects invalid WKB', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table target(g GEOMETRY)');
      const appender = await connection.createAppender('target');
      assert.throws(
        () => appender.appendGeometry(geometryValue(new Uint8Array([1, 2, 3]))),
        /Could not convert BLOB to GEOMETRY/,
      );
    });
  });
  test('append list starting with null requires a type', async () => {
    await withConnection(async (connection) => {
      await connection.run('create table target(l INTEGER[])');
      const appender = await connection.createAppender('target');
      const value = listValue([null, 1]);
      assert.throws(
        () => appender.appendList(value),
        /Cannot create non-null values of type SQLNULL/,
      );
      appender.appendList(value, LIST(INTEGER));
      appender.endRow();
      appender.closeSync();
      const reader = await connection.runAndReadAll('from target');
      assert.deepEqual(reader.getRows(), [[value]]);
    });
  });
  // Casting null to every type's toString() parses a 70,000-value ENUM, which
  // DuckDB 2.0 does about 5x slower than 1.5.6; on slow runners this can exceed
  // the default timeout. See https://github.com/duckdb/duckdb-node-neo/issues/522
  test("every type's toString() round-trips through DuckDB", { timeout: 30_000 }, async () => {
    await withConnection(async (connection) => {
      const columnNameAndTypeObjects =
        createTestAllTypesColumnNameAndTypeObjects();

      const result = await connection.run(
        `select ${columnNameAndTypeObjects
          .map(
            ({ name, type }) =>
              `cast(null as ${type}) as "${name.replaceAll(`"`, `""`)}"`,
          )
          .join(', ')}`,
      );

      assertColumns(result, columnNameAndTypeObjects);
    });
  });
});
