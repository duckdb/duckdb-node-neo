# DuckDB Node API

An API for using [DuckDB](https://duckdb.org/) in [Node](https://nodejs.org/).

This is a high-level API meant for applications.
It depends on low-level bindings that adhere closely to [DuckDB's C API](https://duckdb.org/docs/api/c/overview),
available separately as [@duckdb/node-bindings](https://www.npmjs.com/package/@duckdb/node-bindings).

## Features

### Main Differences from [duckdb-node](https://www.npmjs.com/package/duckdb)
* Native support for Promises; no need for separate [duckdb-async](https://www.npmjs.com/package/duckdb-async) wrapper.
* DuckDB-specific API; not based on the [SQLite Node API](https://www.npmjs.com/package/sqlite3).
* Lossless & efficent support for values of all [DuckDB data types](https://duckdb.org/docs/sql/data_types/overview).
* Wraps [released DuckDB binaries](https://github.com/duckdb/duckdb/releases) instead of rebuilding DuckDB.
* Built on [DuckDB's C API](https://duckdb.org/docs/api/c/overview); exposes more functionality.

### Roadmap

Some features are not yet complete. See the [issues list on GitHub](https://github.com/duckdb/duckdb-node-neo/issues)
for the most up-to-date roadmap.

### Supported Platforms

- Linux arm64 glibc
- Linux arm64 musl
- Linux x64 glibc
- Linux x64 musl
- Mac OS X (Darwin) arm64 (Apple Silicon)
- Mac OS X (Darwin) x64 (Intel)
- Windows (Win32) arm64
- Windows (Win32) x64

## Examples

### Get Basic Information

```ts
import duckdb from '@duckdb/node-api';

console.log(duckdb.version());

console.log(duckdb.configurationOptionDescriptions());
```

### Connect

```ts
import { DuckDBConnection } from '@duckdb/node-api';

const connection = await DuckDBConnection.create();
```

This uses the default instance.
For advanced usage, you can create instances explicitly.

### Create Instance

```ts
import { DuckDBInstance } from '@duckdb/node-api';
```

Create with an in-memory database:
```ts
const instance = await DuckDBInstance.create(':memory:');
```

Equivalent to the above:
```ts
const instance = await DuckDBInstance.create();
```

Read from and write to a database file, which is created if needed:
```ts
const instance = await DuckDBInstance.create('my_duckdb.db');
```

Set [configuration options](https://duckdb.org/docs/stable/configuration/overview.html#configuration-reference):
```ts
const instance = await DuckDBInstance.create('my_duckdb.db', {
  threads: '4'
});
```

### Instance Cache

Multiple instances in the same process should not
attach the same database.

To prevent this, an instance cache can be used:
```ts
const instance = await DuckDBInstance.fromCache('my_duckdb.db');
```

This uses the default instance cache. For advanced usage, you can create
instance caches explicitly:
```ts
import { DuckDBInstanceCache } from '@duckdb/node-api';

const cache = new DuckDBInstanceCache();
const instance = await cache.getOrCreateInstance('my_duckdb.db');
```

### Connect to Instance

```ts
const connection = await instance.connect();
```

### Disconnect

Connections will be disconnected automatically soon after their reference
is dropped, but you can also disconnect explicitly if and when you want:

```ts
connection.disconnectSync();
```

or, equivalently:

```ts
connection.closeSync();
```

### One Operation at a Time per Connection

A connection runs one operation at a time: DuckDB holds the connection's
lock while a query runs. Async methods like `run` and `stream` do their
work on a background thread, so JS can call the connection again while
one is still running. When it does:

- Another async call waits for the first to finish, occupying a thread
  from Node's pool while it waits.
- Some calls block the event loop until the running query finishes:
  `start` and `startStream`, `createAppender`, an appender's `flushSync`
  and `closeSync`, `getTableNames`, and the `register*Function` methods.

Await each operation before starting the next on the same connection. To
run queries concurrently, use one connection per query. To stop a running
query, call `connection.interrupt()`.

### Run SQL

```ts
const result = await connection.run('from test_all_types()');
```

If the SQL has several statements, `run` without values returns the
result of the first query, such as a `select`, or of the last statement
if none is a query. `run` with values, `stream`, `start`, and
`startStream` return the result of the last statement.

### Look Up Catalog Entries

```ts
import { CatalogEntryType, DuckDBInstance } from '@duckdb/node-api';

const instance = await DuckDBInstance.create();
const connection = await instance.connect();
try {
  await connection.run('begin');
  await connection.run('create view example as select 42 as i');

  const catalog = connection.clientContext.getCatalog('memory')!;
  console.log(catalog.typeName); // duckdb (backend type)
  console.log(connection.clientContext.getCatalog('missing')); // null
  console.log(
    catalog.getEntry(CatalogEntryType.TABLE, 'main', 'missing')
  ); // null

  const entry = catalog.getEntry(
    CatalogEntryType.TABLE, 'main', 'example'
  )!;
  await connection.run('rollback');

  // Snapshotted metadata remains readable after disconnect, too.
  console.log(entry.name); // example
  console.log(CatalogEntryType[entry.type]); // VIEW (actual entry type)
} finally {
  connection.disconnectSync();
  instance.closeSync();
}
```

`getCatalog` requires an active transaction and returns `null` otherwise.
`getEntry` finds the catalog by name again on each call, so it uses
whichever database is attached under that name now. It throws if the
connection is disconnected, if no transaction is active, or if no catalog
has the name, such as after `DETACH`.

When using a client context from a registered function's callback, perform
catalog lookups synchronously in that callback. Store entry snapshots in
bind data for use in later callbacks.

Catalog `typeName` and entry `name` and `type` are snapshots. They remain
readable after `COMMIT`, `ROLLBACK`, `DETACH`, or disconnect, but do not
track later changes. Acquire a new catalog in a valid transaction and
connection for current metadata.

### Parameterize SQL

```ts
const prepared = await connection.prepare('select $1, $2, $3');
prepared.bindVarchar(1, 'duck');
prepared.bindInteger(2, 42);
prepared.bindList(3, listValue([10, 11, 12]), LIST(INTEGER));
// OR, with type inference: prepared.bindList(3, [10, 11, 12]);
const result = await prepared.run();
```

A statement runs with the values bound when `run` or `stream` is called.
Until that finishes, binding or clearing values throws "Prepared statement
is executing", so await it before binding new values.

or:

```ts
const prepared = await connection.prepare('select $a, $b, $c');
prepared.bind({
  'a': 'duck',
  'b': 42,
  'c': listValue([10, 11, 12]),
}, {
  'a': VARCHAR,
  'b': INTEGER,
  'c': LIST(INTEGER),
});
const result = await prepared.run();
```

or even:

```ts
const result = await connection.run('select $a, $b, $c', {
  'a': 'duck',
  'b': 42,
  'c': listValue([10, 11, 12]),
}, {
  'a': VARCHAR,
  'b': INTEGER,
  'c': LIST(INTEGER),
});
```

Unspecified types will be inferred:

```ts
const result = await connection.run('select $a, $b, $c', {
  'a': 'duck',
  'b': 42,
  'c': listValue([10, 11, 12]),
});
```

The type of a list or array is inferred from its first item, and the type
of a map from its first entry. If that item or value is `null` but a later
one is not, specify the type; otherwise binding throws.

### Specifying Values

Values of many data types are represented using one of the JS primitives
`boolean`, `number`, `bigint`, or `string`.
Also, any type can have `null` values.

Values of some data types need to be constructed using special functions.
These are:

| Type | Function |
| ---- | -------- |
| `ARRAY` | `arrayValue` |
| `BIT` | `bitValue` |
| `BLOB` | `blobValue` |
| `DATE` | `dateValue` |
| `DECIMAL` | `decimalValue` |
| `GEOMETRY` | `geometryValue` |
| `INTERVAL` | `intervalValue` |
| `LIST` | `listValue` |
| `MAP` | `mapValue` |
| `STRUCT` | `structValue` |
| `STRUCT` (unnamed, a tuple) | `tupleValue` |
| `TIME` | `timeValue` |
| `TIMETZ` | `timeTZValue` |
| `TIMESTAMP` | `timestampValue` |
| `TIMESTAMPTZ` | `timestampTZValue` |
| `TIMESTAMPTZ_NS` | `timestampTZNanosValue` |
| `TIMESTAMP_S` | `timestampSecondsValue` |
| `TIMESTAMP_MS` | `timestampMillisValue` |
| `TIMESTAMP_NS` | `timestampNanosValue` |
| `UNION` | `unionValue` |
| `UUID` | `uuidValue` |

A `GEOMETRY` value holds WKB bytes. The DuckDB C API cannot create
`GEOMETRY` values, so one is bound or appended as a `BLOB`, which DuckDB
converts where the target type is known, such as a `GEOMETRY` column or
an explicit cast. Elsewhere, cast the parameter, as in
`ST_AsText($1::GEOMETRY)`.

Alternatively, `jsToDuckDBValue` converts a plain JS value to the form
a given DuckDB type expects, so these functions need not be called
directly:

```ts
import { jsToDuckDBValue, DATE, TIMESTAMP_MS } from '@duckdb/node-api';

jsToDuckDBValue(new Date('2024-01-15T12:34:56.789Z'), TIMESTAMP_MS);
// same as timestampMillisValue(1705322096789n)

jsToDuckDBValue(new Date('2024-01-15T00:00:00.000Z'), DATE);
// same as dateValue(19737)

jsToDuckDBValue(null, DATE); // null, for any type
```

It is generic over the type, so a statically known one checks its input:

```ts
jsToDuckDBValue(new Date(), TIMESTAMP); // ok
jsToDuckDBValue(new Date(), INTEGER);   // rejected at compile time
```

What each type accepts is given by `JSInputTypeForTypeId`, and by
`JSInputTypeFor` when keyed by a `DuckDBType`. These are wider than
what is read back where a second spelling is unambiguous: `BIGINT` and
the wider integers accept `number` as well as `bigint`, and `DECIMAL`
accepts either a double or a raw scaled `bigint`.

The result is a `DuckDBValue`, which is what `appendValue`,
`bindValue`, and `setRows` all accept.

### Stream Results

Streaming results evaluate lazily when rows are read.

```ts
const result = await connection.stream('from range(10_000)');
```

### Close Results

Results are destroyed automatically soon after their reference is
dropped, but you can also close them explicitly to free their memory:

```ts
result.closeSync();
```

From DuckDB 2.0, a streaming result that hasn't been read to the end, or
a pending result that hasn't been executed, blocks its connection: the
next statement on it fails until the result is closed. A result reader
or pending result can be closed the same way:

```ts
const reader = await connection.streamAndReadUntil(sql, 100);
reader.closeSync();
const rows = reader.getRows(); // rows already read stay available
```

Column names and types also stay available after closing; reading more
rows throws.

The same applies to appenders: from DuckDB 2.0, an appender can't flush
while its connection has such a result. Appenders flush on `flushSync()`
and `closeSync()`, and automatically about every 204,800 rows, so with a
streaming result open, appending fails at the next flush, and the rows
appended since the last successful flush are lost. Read the result to the
end or close it before appending, or append on a separate connection.
Close appenders explicitly too: one that is flushed when it's garbage
collected can't report a failure. That flush also can't call JS functions,
so if the table uses one, for example in a check constraint, the rows are
lost.

### Close with `using`

Every class with a `closeSync`, `disconnectSync`, or `destroySync` method
implements `Symbol.dispose`: instances, connections, prepared statements,
results, result readers, pending results, appenders, file handles, and
scalar and table functions. A `using` declaration closes the object on
every way out of the scope, including a thrown error:

```ts
{
  using result = await connection.stream('from range(10_000)');
  const chunk = await result.fetchChunk();
  // ...
} // result is closed here
```

`using` needs TypeScript 5.2 or a runtime with native support;
`Symbol.dispose` exists from Node 20. `DisposableStack` closes several
objects at once and is built in from Node 24; earlier versions need a
polyfill. Closing explicitly inside the scope is fine; the dispose at the
end then does nothing.

Disposing an appender flushes it, as `closeSync()` does, also when the
scope exits because of an error, so the rows appended before the error end
up in the table. For all-or-nothing, clear before rethrowing:

```ts
using appender = await connection.createAppender('t');
try {
  // append rows...
} catch (err) {
  appender.clear();
  throw err;
}
```

Disposal runs in reverse declaration order. Declare an appender before any
streaming result on the same connection, or the appender is disposed while
the result still blocks the connection, and on DuckDB 2.0 that flush fails
and its rows are lost. Appending on a separate connection avoids the
question.

### Inspect Result Metadata

Get column names and types:
```ts
const columnNames = result.columnNames();
const columnTypes = result.columnTypes();
```

### Read Result Data

Run and read all data:
```ts
const reader = await connection.runAndReadAll('from test_all_types()');
const rows = reader.getRows();
// OR: const columns = reader.getColumns();
```

Stream and read up to (at least) some number of rows:
```ts
const reader = await connection.streamAndReadUntil(
  'from range(5000)',
  1000
);
const rows = reader.getRows();
// rows.length === 2048. (Rows are read in chunks of 2048.)
```

Read rows incrementally:
```ts
const reader = await connection.streamAndRead('from range(5000)');
reader.readUntil(2000);
// reader.currentRowCount === 2048 (Rows are read in chunks of 2048.)
// reader.done === false
reader.readUntil(4000);
// reader.currentRowCount === 4096
// reader.done === false
reader.readUntil(6000);
// reader.currentRowCount === 5000
// reader.done === true
```

### Get Result Data

Result data can be retrieved in a variety of forms:

```ts
const reader = await connection.runAndReadAll(
  'from range(3) select range::int as i, 10 + i as n'
);

const rows = reader.getRows();
// [ [0, 10], [1, 11], [2, 12] ]

const rowObjects = reader.getRowObjects();
// [ { i: 0, n: 10 }, { i: 1, n: 11 }, { i: 2, n: 12 } ]

const columns = reader.getColumns();
// [ [0, 1, 2], [10, 11, 12] ]

const columnsObject = reader.getColumnsObject();
// { i: [0, 1, 2], n: [10, 11, 12] }
```

### Convert Result Data

By default, data values that cannot be represented as JS built-ins
are returned as specialized JS objects; see `Inspect Data Values` below.

To retrieve data in a different form, such as JS built-ins or values that
can be losslessly serialized to JSON, use the `JS` or `Json` forms of the
above result data methods.

Custom converters can be supplied as well. See the implementations of
[JSDuckDBValueConverter](https://github.com/duckdb/duckdb-node-neo/blob/main/api/src/JSDuckDBValueConverter.ts)
and [JsonDuckDBValueConverters](https://github.com/duckdb/duckdb-node-neo/blob/main/api/src/JsonDuckDBValueConverter.ts)
for how to do this.

Examples (using the `Json` forms):

```ts
const reader = await connection.runAndReadAll(
  'from test_all_types() select bigint, date, interval limit 2'
);

const rows = reader.getRowsJson();
// [
//   [
//     "-9223372036854775808",
//     "5877642-06-25 (BC)",
//     { "months": 0, "days": 0, "micros": "0" }
//   ],
//   [
//     "9223372036854775807",
//     "5881580-07-10",
//     { "months": 999, "days": 999, "micros": "999999999" }
//   ]
// ]

const rowObjects = reader.getRowObjectsJson();
// [
//   {
//     "bigint": "-9223372036854775808",
//     "date": "5877642-06-25 (BC)",
//     "interval": { "months": 0, "days": 0, "micros": "0" }
//   },
//   {
//     "bigint": "9223372036854775807",
//     "date": "5881580-07-10",
//     "interval": { "months": 999, "days": 999, "micros": "999999999" }
//   }
// ]

const columns = reader.getColumnsJson();
// [
//   [ "-9223372036854775808", "9223372036854775807" ],
//   [ "5877642-06-25 (BC)", "5881580-07-10" ],
//   [
//     { "months": 0, "days": 0, "micros": "0" },
//     { "months": 999, "days": 999, "micros": "999999999" }
//   ]
// ]

const columnsObject = reader.getColumnsObjectJson();
// {
//   "bigint": [ "-9223372036854775808", "9223372036854775807" ],
//   "date": [ "5877642-06-25 (BC)", "5881580-07-10" ],
//   "interval": [
//     { "months": 0, "days": 0, "micros": "0" },
//     { "months": 999, "days": 999, "micros": "999999999" }
//   ]
// }
```

These methods handle nested types as well:

```ts
const reader = await connection.runAndReadAll(
  'from test_all_types() select int_array, struct, map, "union" limit 2'
);

const rows = reader.getRowsJson();
// [
//   [
//     [],
//     { "a": null, "b": null },
//     [],
//     { "tag": "name", "value": "Frank" }
//   ],
//   [
//     [ 42, 999, null, null, -42],
//     { "a": 42, "b": "🦆🦆🦆🦆🦆🦆" },
//     [
//       { "key": "key1", "value": "🦆🦆🦆🦆🦆🦆" },
//       { "key": "key2", "value": "goose" }
//     ],
//     { "tag": "age", "value": 5 }
//   ]
// ]

const rowObjects = reader.getRowObjectsJson();
// [
//   {
//     "int_array": [],
//     "struct": { "a": null, "b": null },
//     "map": [],
//     "union": { "tag": "name", "value": "Frank" }
//   },
//   {
//     "int_array": [ 42, 999, null, null, -42 ],
//     "struct": { "a": 42, "b": "🦆🦆🦆🦆🦆🦆" },
//     "map": [
//       { "key": "key1", "value": "🦆🦆🦆🦆🦆🦆" },
//       { "key": "key2", "value": "goose" }
//     ],
//     "union": { "tag": "age", "value": 5 }
//   }
// ]

const columns = reader.getColumnsJson();
// [
//   [
//     [],
//     [42, 999, null, null, -42]
//   ],
//   [
//     { "a": null, "b": null },
//     { "a": 42, "b": "🦆🦆🦆🦆🦆🦆" }
//   ],
//   [
//     [],
//     [
//       { "key": "key1", "value": "🦆🦆🦆🦆🦆🦆" },
//       { "key": "key2", "value": "goose"}
//     ]
//   ],
//   [
//     { "tag": "name", "value": "Frank" },
//     { "tag": "age", "value": 5 }
//   ]
// ]

const columnsObject = reader.getColumnsObjectJson();
// {
//   "int_array": [
//     [],
//     [42, 999, null, null, -42]
//   ],
//   "struct": [
//     { "a": null, "b": null },
//     { "a": 42, "b": "🦆🦆🦆🦆🦆🦆" }
//   ],
//   "map": [
//     [],
//     [
//       { "key": "key1", "value": "🦆🦆🦆🦆🦆🦆" },
//       { "key": "key2", "value": "goose" }
//     ]
//   ],
//   "union": [
//     { "tag": "name", "value": "Frank" },
//     { "tag": "age", "value": 5 }
//   ]
// }
```

Column names and types can also be serialized to JSON:
```ts
const columnNamesAndTypes = reader.columnNamesAndTypesJson();
// {
//   "columnNames": [
//     "int_array",
//     "struct",
//     "map",
//     "union"
//   ],
//   "columnTypes": [
//     {
//       "typeId": 24,
//       "valueType": {
//         "typeId": 4
//       }
//     },
//     {
//       "typeId": 25,
//       "entryNames": [
//         "a",
//         "b"
//       ],
//       "entryTypes": [
//         {
//           "typeId": 4
//         },
//         {
//           "typeId": 17
//         }
//       ]
//     },
//     {
//       "typeId": 26,
//       "keyType": {
//         "typeId": 17
//       },
//       "valueType": {
//         "typeId": 17
//       }
//     },
//     {
//       "typeId": 28,
//       "memberTags": [
//         "name",
//         "age"
//       ],
//       "memberTypes": [
//         {
//           "typeId": 17
//         },
//         {
//           "typeId": 3
//         }
//       ]
//     }
//   ]
// }

const columnNameAndTypeObjects = reader.columnNameAndTypeObjectsJson();
// [
//   {
//     "columnName": "int_array",
//     "columnType": {
//       "typeId": 24,
//       "valueType": {
//         "typeId": 4
//       }
//     }
//   },
//   {
//     "columnName": "struct",
//     "columnType": {
//       "typeId": 25,
//       "entryNames": [
//         "a",
//         "b"
//       ],
//       "entryTypes": [
//         {
//           "typeId": 4
//         },
//         {
//           "typeId": 17
//         }
//       ]
//     }
//   },
//   {
//     "columnName": "map",
//     "columnType": {
//       "typeId": 26,
//       "keyType": {
//         "typeId": 17
//       },
//       "valueType": {
//         "typeId": 17
//       }
//     }
//   },
//   {
//     "columnName": "union",
//     "columnType": {
//       "typeId": 28,
//       "memberTags": [
//         "name",
//         "age"
//       ],
//       "memberTypes": [
//         {
//           "typeId": 17
//         },
//         {
//           "typeId": 3
//         }
//       ]
//     }
//   }
// ]
```

### Infer JS Types from DuckDB Types

The mapping each converter applies is also available at the type level.
`JSTypeFor` gives the JS type that `getRowsJS` and the other `JS` methods
produce for a given DuckDB type; `JsonTypeFor` does the same for the `Json`
methods.

```ts
import {
  JSTypeFor,
  JsonTypeFor,
  DuckDBBigIntType,
  DuckDBIntegerType,
  DuckDBTimestampTZType,
} from '@duckdb/node-api';

type A = JSTypeFor<DuckDBIntegerType>;     // number
type B = JSTypeFor<DuckDBBigIntType>;      // bigint
type C = JSTypeFor<DuckDBTimestampTZType>; // Date

type D = JsonTypeFor<DuckDBBigIntType>;      // string
type E = JsonTypeFor<DuckDBTimestampTZType>; // string
```

The two differ wherever a value has no lossless JSON form: 64-bit and
wider integers, temporal types, `DECIMAL`, `BLOB`, `BIT` and `GEOMETRY`
render as strings, and `FLOAT` and `DOUBLE` widen to `number | string`
so that Infinity and NaN survive.

Both are also available keyed by type id, as `JSTypeForTypeId` and
`JsonTypeForTypeId`, which is the form to use when the id is what you have:

```ts
type F = JSTypeForTypeId[DuckDBTypeId.INTEGER]; // number
```

These describe non-NULL values. Since any column can be NULL, a value read
from one is `JSTypeFor<T> | null`.

### Fetch Chunks

Fetch all chunks:
```ts
const chunks = await result.fetchAllChunks();
```

Fetch one chunk at a time:
```ts
const chunks = [];
while (true) {
  const chunk = await result.fetchChunk();
  // Last chunk will have zero rows.
  if (chunk.rowCount === 0) {
    break;
  }
  chunks.push(chunk);
}
```

For materialized (non-streaming) results, chunks can be read by index:
```ts
const rowCount = result.rowCount;
const chunkCount = result.chunkCount;
for (let i = 0; i < chunkCount; i++) {
  const chunk = result.getChunk(i);
  // ...
}
```

Get chunk data:
```ts
const rows = chunk.getRows();

const rowObjects =
  chunk.getRowObjects(result.deduplicatedColumnNames());

const columns = chunk.getColumns();

const columnsObject =
  chunk.getColumnsObject(result.deduplicatedColumnNames());
```

Get chunk data (one value at a time)
```ts
const columns = [];
const columnCount = chunk.columnCount;
for (let columnIndex = 0; columnIndex < columnCount; columnIndex++) {
  const columnValues = [];
  const columnVector = chunk.getColumnVector(columnIndex);
  const itemCount = columnVector.itemCount;
  for (let itemIndex = 0; itemIndex < itemCount; itemIndex++) {
    const value = columnVector.getItem(itemIndex);
    columnValues.push(value);
  }
  columns.push(columnValues);
}
```

### Inspect Data Types

```ts
import { DuckDBTypeId } from '@duckdb/node-api';

if (columnType.typeId === DuckDBTypeId.ARRAY) {
  const arrayValueType = columnType.valueType;
  const arrayLength = columnType.length;
}

if (columnType.typeId === DuckDBTypeId.DECIMAL) {
  const decimalWidth = columnType.width;
  const decimalScale = columnType.scale;
}

if (columnType.typeId === DuckDBTypeId.ENUM) {
  const enumValues = columnType.values;
}

if (columnType.typeId === DuckDBTypeId.LIST) {
  const listValueType = columnType.valueType;
}

if (columnType.typeId === DuckDBTypeId.MAP) {
  const mapKeyType = columnType.keyType;
  const mapValueType = columnType.valueType;
}

if (columnType.typeId === DuckDBTypeId.STRUCT) {
  const structEntryNames = columnType.names;
  const structEntryTypes = columnType.valueTypes;
}

if (columnType.typeId === DuckDBTypeId.UNION) {
  const unionMemberTags = columnType.memberTags;
  const unionMemberTypes = columnType.memberTypes;
}

// For the JSON type (https://duckdb.org/docs/data/json/json_type)
if (columnType.alias === 'JSON') {
  const json = JSON.parse(columnValue);
}
```

Every type implements toString.
The result is both human-friendly and readable by DuckDB in an appropriate expression.

```ts
const typeString = columnType.toString();
```

### Inspect Data Values

```ts
import { DuckDBTypeId } from '@duckdb/node-api';

if (columnType.typeId === DuckDBTypeId.ARRAY) {
  const arrayItems = columnValue.items; // array of values
  const arrayString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.BIT) {
  const bools = columnValue.toBools(); // array of booleans
  const bits = columnValue.toBits(); // arrary of 0s and 1s
  const bitString = columnValue.toString(); // string of '0's and '1's
}

if (columnType.typeId === DuckDBTypeId.BLOB) {
  const blobBytes = columnValue.bytes; // Uint8Array
  const blobString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.DATE) {
  const dateDays = columnValue.days;
  const dateString = columnValue.toString();
  const { year, month, day } = columnValue.toParts();
}

if (columnType.typeId === DuckDBTypeId.DECIMAL) {
  const decimalWidth = columnValue.width;
  const decimalScale = columnValue.scale;
  // Scaled-up value. Represented number is value/(10^scale).
  const decimalValue = columnValue.value; // bigint
  const decimalString = columnValue.toString();
  const decimalDouble = columnValue.toDouble();
}

if (columnType.typeId === DuckDBTypeId.INTERVAL) {
  const intervalMonths = columnValue.months;
  const intervalDays = columnValue.days;
  const intervalMicros = columnValue.micros; // bigint
  const intervalString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.LIST) {
  const listItems = columnValue.items; // array of values
  const listString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.MAP) {
  const mapEntries = columnValue.entries; // array of { key, value }
  const mapString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.STRUCT) {
  if (columnType.isTuple) {
    // An unnamed struct, such as (1, 'a'): items in entry order
    const tupleItems = columnValue.items; // array of values
  } else {
    // { name1: value1, name2: value2, ... }
    const structEntries = columnValue.entries;
  }
  const structString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.TIMESTAMP_MS) {
  const timestampMillis = columnValue.milliseconds; // bigint
  const timestampMillisString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.TIMESTAMP_NS) {
  const timestampNanos = columnValue.nanoseconds; // bigint
  const timestampNanosString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.TIMESTAMP_S) {
  const timestampSecs = columnValue.seconds; // bigint
  const timestampSecsString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.TIMESTAMP_TZ) {
  const timestampTZMicros = columnValue.micros; // bigint
  const timestampTZString = columnValue.toString();
  const {
    date: { year, month, day },
    time: { hour, min, sec, micros },
  } = columnValue.toParts();
}

if (columnType.typeId === DuckDBTypeId.TIMESTAMP) {
  const timestampMicros = columnValue.micros; // bigint
  const timestampString = columnValue.toString();
  const {
    date: { year, month, day },
    time: { hour, min, sec, micros },
  } = columnValue.toParts();
}

if (columnType.typeId === DuckDBTypeId.TIME_TZ) {
  const timeTZMicros = columnValue.micros; // bigint
  const timeTZOffset = columnValue.offset;
  const timeTZString = columnValue.toString();
  const {
    time: { hour, min, sec, micros },
    offset,
  } = columnValue.toParts();
}

if (columnType.typeId === DuckDBTypeId.TIME) {
  const timeMicros = columnValue.micros; // bigint
  const timeString = columnValue.toString();
  const { hour, min, sec, micros } = columnValue.toParts();
}

if (columnType.typeId === DuckDBTypeId.UNION) {
  const unionTag = columnValue.tag;
  const unionValue = columnValue.value;
  const unionValueString = columnValue.toString();
}

if (columnType.typeId === DuckDBTypeId.UUID) {
  const uuidHugeint = columnValue.hugeint; // bigint
  const uuidString = columnValue.toString();
}

// other possible values are: null, boolean, number, bigint, or string
```

### Convert Data Values to Strings

Every value with its own class has a `toString` method. For a LIST, ARRAY,
STRUCT, MAP, or tuple, DuckDB can read the result back: casting the text to
the value's type gives the same value, except as described below. The text
isn't always identical to the result of casting the value to VARCHAR in
DuckDB.

```ts
const reader = await connection.runAndReadAll(
  `select {'name': 'it''s', 'days': [DATE '2020-01-02']} as v`
);
const text = reader.getRows()[0][0].toString();
// {'name': 'it\'s', 'days': ['2020-01-02']}

await connection.run(
  `select $1::STRUCT("name" VARCHAR, "days" DATE[])`,
  [text]
);
```

| Type | Format |
|---|---|
| LIST, ARRAY | `[1, 2]` |
| STRUCT | `{'a': 1, 'b': 2}` |
| MAP | `{'a'=1, 'b'=2}` |
| Tuple | `(1, 'a')` |

Inside these containers:

- Numbers (including DECIMAL and BIGNUM), booleans, and `NULL` are not
  quoted.
- Nested containers are not quoted. Their contents follow these same rules.
- A UNION or VARIANT is written as the value it holds.
- Everything else is put in single quotes: strings, enums, blobs, dates,
  times, timestamps, intervals, UUIDs, bits, and geometries. STRUCT keys
  are quoted, too.
- Inside quotes, `\` is written as `\\` and `'` as `\'`.

Values that aren't inside a container are not quoted.

The text doesn't include the type, so you need to know it to read the text
back. For example, `[42]` could be an `INTEGER[]` or a `DOUBLE[]`. Even
with the type, some values can't be fully read back:

| Type | What happens |
|---|---|
| UNION | The tag isn't in the text, so DuckDB chooses the member. If no member accepts text, the cast fails or gives `NULL`. |
| VARIANT | The inner type isn't in the text, so the value is read as a string. |
| GEOMETRY | The text is escaped WKB, which can't be cast directly to GEOMETRY. Cast through BLOB instead: `text::BLOB[]::GEOMETRY[]`. |
| JSON in a LIST | DuckDB reads text cast to `JSON[]` as one JSON document, so the cast fails. Cast through VARCHAR instead: `text::VARCHAR[]::JSON[]`. |
| Empty tuple | It is read from DuckDB as an empty struct, so its text is `{}`. |
| TIMESTAMPTZ | The minimum and maximum values can be out of range when cast back, depending on the timezone offset. |

### Displaying Timezones

Converting a TIMESTAMP_TZ or TIMESTAMPTZ_NS value to a string depends on
a timezone offset. By default, this is set to the offset for the local
timezone when the Node process is started.

To change it, set the `timezoneOffsetInMinutes`
property of `DuckDBTimestampTZValue`:

```ts
DuckDBTimestampTZValue.timezoneOffsetInMinutes = -8 * 60;
const pst = DuckDBTimestampTZValue.Epoch.toString();
// 1969-12-31 16:00:00-08

DuckDBTimestampTZValue.timezoneOffsetInMinutes = +1 * 60;
const cet = DuckDBTimestampTZValue.Epoch.toString();
// 1970-01-01 01:00:00+01
```

`DuckDBTimestampTZNanosecondsValue` (TIMESTAMPTZ_NS) uses the same
`DuckDBTimestampTZValue.timezoneOffsetInMinutes` setting.

Note that the timezone offset used for this string
conversion is distinct from the `TimeZone` setting of DuckDB.

The following sets this offset to match the `TimeZone` setting of DuckDB:

```ts
const reader = await connection.runAndReadAll(
  `select (timezone(current_timestamp) / 60)::int`
);
DuckDBTimestampTZValue.timezoneOffsetInMinutes =
  reader.getColumns()[0][0];
```

### Append To Table

```ts
await connection.run(
  `create or replace table target_table(i integer, v varchar)`
);

const appender = await connection.createAppender('target_table');

appender.appendInteger(42);
appender.appendVarchar('duck');
appender.endRow();

appender.flushSync();

appender.appendInteger(123);
appender.appendVarchar('mallard');
appender.endRow();

appender.clear(); // discards the unflushed 'mallard' row

appender.appendInteger(17);
appender.appendVarchar('goose');
appender.endRow();

appender.closeSync(); // also flushes
```

### Append Data Chunk

```ts
await connection.run(
  `create or replace table target_table(i integer, v varchar)`
);

const appender = await connection.createAppender('target_table');

const chunk = DuckDBDataChunk.create([INTEGER, VARCHAR]);
chunk.setColumns([
  [42, 123, 17],
  ['duck', 'mallad', 'goose'],
]);
// OR:
// chunk.setRows([
//   [42, 'duck'],
//   [123, 'mallard'],
//   [17, 'goose'],
// ]);

appender.appendDataChunk(chunk);
appender.flushSync();
```

See "Specifying Values" above for how to supply values to the appender.

### Append Data Chunk of JS Values

`setRowsConverted` and `setColumnsConverted` fill a data chunk from
values in another representation, converting on the way in.
`JSToDuckDBValueConverter` converts from plain JS, so a `Date` can be
written to a `TIMESTAMP` column without constructing a
`DuckDBTimestampValue` first:

```ts
import {
  DuckDBDataChunk,
  JSToDuckDBValueConverter,
  INTEGER,
  TIMESTAMP,
  VARCHAR,
} from '@duckdb/node-api';

await connection.run(
  `create or replace table target_table(
    i integer, v varchar, t timestamp
  )`
);

const appender = await connection.createAppender('target_table');

const chunk = DuckDBDataChunk.create([INTEGER, VARCHAR, TIMESTAMP]);
chunk.setRowsConverted(
  [
    [42, 'duck', new Date('2024-01-15T12:34:56.000Z')],
    [123, 'mallard', null],
  ],
  JSToDuckDBValueConverter
);

appender.appendDataChunk(chunk);
appender.flushSync();
```

The column types come from the chunk, so no types are passed to the
converter. `setColumnValuesConverted` does the same for a single
column.

### Buffer Rows Into Data Chunks

`DuckDBDataChunkWriter` accumulates rows and emits them as filled data
chunks, for callers producing a row at a time. `forAppender` takes the
column types from the appender:

```ts
import {
  DuckDBDataChunkWriter,
  JSToDuckDBValueConverter,
} from '@duckdb/node-api';

await connection.run(
  `create or replace table target_table(i integer, v varchar)`
);

const appender = await connection.createAppender('target_table');

const writer = DuckDBDataChunkWriter.forAppender(appender, {
  converter: JSToDuckDBValueConverter,
});

writer.appendRow([42, 'duck']);
writer.appendRow([123, 'mallard']);
writer.appendRow([17, 'goose']);

// Emits the buffered rows. The last chunk is usually a partial one.
writer.flush();
appender.closeSync();
```

A chunk is emitted every `rowsPerDataChunk` rows, which defaults to the
DuckDB vector size. Omit the converter to write `DuckDBValue`s instead.
Rows are copied as they are appended, so the same array can be reused
across calls.

Callers who already have rows in chunk-sized batches do not need a writer;
filling a data chunk directly, as above, avoids the buffering.

### Scalar Functions

```ts
connection.registerScalarFunction(
  DuckDBScalarFunction.create({
    name: 'my_add',
    mainFunction: (info, input, output) => {
      const v0 = input.getColumnVector(0);
      const v1 = input.getColumnVector(1);
      for (let rowIndex = 0; rowIndex < input.rowCount; rowIndex++) {
        output.setItem(
          rowIndex,
          v0.getItem(rowIndex) + v1.getItem(rowIndex)
        );
      }
      output.flush();
    },
    returnType: INTEGER,
    parameterTypes: [INTEGER, INTEGER],
  })
);
const reader = await connection.runAndReadAll('select my_add(2, 3)');
const rows = reader.getRows();
// [ [ 5 ] ]
```

An optional `initFunction` runs once per DuckDB worker thread, giving each thread
its own state:

```ts
connection.registerScalarFunction(
  DuckDBScalarFunction.create({
    name: 'my_counter',
    initFunction: (initInfo) => {
      initInfo.setState({ next: 0 });
    },
    mainFunction: (functionInfo, input, output) => {
      const state = functionInfo.state as { next: number };
      for (let rowIndex = 0; rowIndex < input.rowCount; rowIndex++) {
        output.setItem(rowIndex, state.next++);
      }
      output.flush();
    },
    returnType: INTEGER,
    volatile: true,
  })
);
const reader = await connection.runAndReadAll(
  'select my_counter() from range(3)'
);
const rows = reader.getRows();
// [ [ 0 ], [ 1 ], [ 2 ] ]
```

Marking the function `volatile` is required whenever its result depends on init
state rather than only on its arguments: without it, DuckDB may treat the call as
constant and evaluate it just once.

Note that this is per-thread state, unlike a table function's `initData`, which is
shared across the scan. Init info also exposes the client context, bind data, and
extra info, and reports errors with `setError`. Callbacks are always run on the JS
thread, so they are serialized even when DuckDB evaluates in parallel.

### Table Functions

```ts
connection.registerTableFunction(
  DuckDBTableFunction.create({
    name: 'my_range',
    parameterTypes: [INTEGER],
    bindFunction: (info) => {
      const count = info.getParameter(0) as number;
      info.addResultColumn('n', INTEGER);
      info.setBindData({ count });
    },
    initFunction: (info) => {
      info.setInitData({ nextRow: 0 });
    },
    mainFunction: (info, output) => {
      const { count } = info.bindData as { count: number };
      const initData = info.initData as { nextRow: number };
      const chunkSize = Math.min(2048, count - initData.nextRow);
      // Set the row count before writing: that is what sizes the
      // vectors.
      // A row count of zero reports that the scan is finished.
      output.rowCount = chunkSize;
      if (chunkSize > 0) {
        const column = output.getColumnVector(0);
        for (let i = 0; i < chunkSize; i++) {
          column.setItem(i, initData.nextRow + i);
        }
        column.flush();
        initData.nextRow += chunkSize;
      }
    },
  })
);
const reader =
  await connection.runAndReadAll('select * from my_range(3)');
const rows = reader.getRows();
// [ [ 0 ], [ 1 ], [ 2 ] ]
```

The main function is called repeatedly until it reports a row count of zero.
Bind data is read-only during the scan; use init data to track progress.

Init can read which result columns DuckDB asks for with `getColumnIndexes`.
Setting `supportsProjectionPushdown: true` limits the output chunk to just
those columns, in that order, and lets DuckDB leave out more of the columns the
query doesn't use. Without it, the output chunk has every result column.

For a scan that runs on several threads, set `maxThreads` from the init function
and give each thread its own state with `localInitFunction`; the main function
reads it with `localInitData`. Callbacks are always run on the JS thread, so they
are serialized even when DuckDB scans in parallel.

### Custom Config Options

```ts
import {
  ConfigOptionScope,
  DuckDBConfigOption,
  INTEGER,
} from '@duckdb/node-api';

connection.registerConfigOption(
  DuckDBConfigOption.create({
    name: 'my_batch_size',
    type: INTEGER,
    defaultValue: 100,
    description: 'Rows per batch for my extension',
  })
);
await connection.run('set my_batch_size = 500');

const setting = connection.getConfigOption('my_batch_size');
// { value: 500, scope: ConfigOptionScope.SESSION }
```

A registered option is a setting of the instance: `SET` changes it,
`current_setting` and `duckdb_settings()` read it, and `getConfigOption`
reads it (or any built-in setting) along with the scope of its current
value. `getConfigOption` returns `null` for a name that is not a setting,
and also for a registered option whose default is NULL, until it is `SET`.
In a registered function's callback, use `clientContext.getConfigOption`.

An option needs a name and a type or default value. A plain `SET` uses the
option's `defaultScope`, which is `SESSION` unless set otherwise.

Whichever of `setType` and `setDefaultValue` runs first fixes the option's
type, and a default value is cast only when it is set. `create` sets the
type first, so the default is cast to it. Setting the type after the
default leaves the default in its own type. A NULL default needs the type
set first; otherwise the option's type becomes NULL and `SET` always
fails.

Registering copies the option, so it can be changed and registered again
under another name; it keeps its type. Registering a name that is already
an option throws. A built-in setting's name is accepted, but then `SET`
changes the built-in setting while reads return the new option, so pick a
name no setting has.

### File System

```ts
import { FileFlag } from '@duckdb/node-api';

const fileSystem = connection.fileSystem;
{
  using writer = fileSystem.openSync('notes.txt', [
    FileFlag.WRITE,
    FileFlag.CREATE,
  ]);
  writer.writeSync(new TextEncoder().encode('hello'));
  writer.syncSync();
}
{
  using reader = fileSystem.openSync('notes.txt', [FileFlag.READ]);
  const buffer = new Uint8Array(reader.size);
  const bytesRead = reader.readSync(buffer);
  const text = new TextDecoder().decode(buffer.subarray(0, bytesRead));
  // 'hello'
}
```

This is DuckDB's file system, so paths go through the same layer as SQL
file access, including any file systems added by extensions. The flags
must include `READ`, `WRITE`, or both; add `CREATE` to create a missing
file, with `CREATE_NEW` to fail if it exists, or `APPEND` to write at the
end. Reads and writes start at `position`, which `seek` moves. `readSync`
returns the number of bytes read, which can be fewer than asked for, and 0
at the end of the file.

A file system is valid only while its connection is open: `openSync`
throws once the connection disconnects or its instance closes. A file
handle stays usable after its connection disconnects, until it is closed
or its instance closes, which closes it. Declare it with `using`, or call
`closeSync()`.

In a registered function's callback, use `clientContext.fileSystem`. It
belongs to the connection running the query. It is unchecked if the
function was registered through more than one instance object, or the
query runs through another instance object for the same database, as
from `DuckDBInstance.fromCache`. Then use the file system only during the
callback, and close its handles before the instance closes, or the
process can crash.

### Copy Functions

```ts
import {
  DuckDBCopyFunction,
  DuckDBFileHandle,
  FileFlag,
} from '@duckdb/node-api';

connection.registerCopyFunction(
  DuckDBCopyFunction.create({
    name: 'tsv',
    globalInitFunction: (info) => {
      const file = info.clientContext.fileSystem.openSync(
        info.filePath,
        [FileFlag.WRITE, FileFlag.CREATE]
      );
      info.setGlobalState({ file });
    },
    sinkFunction: (info, input) => {
      const { file } = info.globalState as { file: DuckDBFileHandle };
      const text = input
        .getRows()
        .map((row) => row.join('\t') + '\n')
        .join('');
      file.writeSync(new TextEncoder().encode(text));
    },
    finalizeFunction: (info) => {
      const { file } = info.globalState as { file: DuckDBFileHandle };
      file.closeSync();
    },
  })
);
await connection.run(
  `copy (select 1 as a, 'x' as b) to 'out.tsv' (format tsv)`
);
// out.tsv: '1\tx\n'
```

A copy function adds a format to `COPY ... TO`, `COPY ... FROM`, or both.
For `COPY ... TO`, the bind function runs once per statement and can read
the columns' types and the statement's `options`. Global init runs once
per output file and sets the state that the file's sink and finalize
calls share. The sink function gets each chunk of rows, which is valid
only during the call, and finalize runs once the file's rows are in, also
when there were none. With `PARTITION_BY`, each partition's file gets its
own global init and finalize. Bind, global init, and finalize are
optional. When the COPY fails, finalize does not run, so a file handle
opened in global init stays open until it is collected or its instance
closes.

Write only to `filePath`. When the target file already exists, it is a
temporary path, and DuckDB renames the file into place after finalize.
With `PARTITION_BY`, it is a generated path inside the partition's
directory.

`options` is a STRUCT with one entry per option, keyed by the upper-cased
option name, or `null` when there are none. Values in parentheses are a
LIST when they share a type, and a tuple when they do not.

For `COPY ... FROM`, set `copyFromFunction` to a table function. It gets
the file path as its one VARCHAR parameter, and the COPY options as named
parameters, so declare each option it accepts with `namedParameterTypes`.
Instead of adding result columns, its bind function reads the target
table's columns with `resultColumnCount`, `getResultColumnName`, and
`getResultColumnType`. The table function is copied when it is set, so
set it up fully first.

Registering copies the function into the instance, so it can be destroyed
afterwards, for example by declaring it with `using`. A copy function
needs a name, and a sink function or a `copyFromFunction`. Registering a
name that is already a format, including a built-in one such as `csv`,
does nothing: the existing format stays.

### Extract Statements

```ts
const extractedStatements = await connection.extractStatements(`
  create or replace table numbers as from range(?);
  from numbers where range < ?;
  drop table numbers;
`);
const parameterValues = [10, 7];
const statementCount = extractedStatements.count;
for (let stmtIndex = 0; stmtIndex < statementCount; stmtIndex++) {
  const prepared = await extractedStatements.prepare(stmtIndex);
  let parameterCount = prepared.parameterCount;
  for (let paramIndex = 1; paramIndex <= parameterCount; paramIndex++) {
    prepared.bindInteger(paramIndex, parameterValues.shift());
  }
  const result = await prepared.run();
  // ...
}
```

Each extracted statement can be prepared once, even if preparing it fails.
To prepare it again, extract the statements again.

If the SQL has no statements, for example if it is empty or only comments,
the count is 0. Running such SQL gives an empty result with no columns.

### Control Evaluation of Tasks

DuckDB splits work into relatively short tasks. By controlling the
evaluation of these tasks explicitly, better cooperative multithreading
can be accomplished. This is especially important for maximum throughput
in the Node environment, which has a small, fixed number of threads for
running asynchronous work.
(See https://docs.libuv.org/en/stable/threadpool.html)

Below is a low-level way of controlling the evaluation of processing.
See the "startThenRead" and "startStreamThenRead" methods for helpers
that do much of this for you.

```ts
import { DuckDBPendingResultState } from '@duckdb/node-api';

async function sleep(ms) {
  return new Promise((resolve) => {
    setTimeout(resolve, ms);
  });
}

const prepared = await connection.prepare('from range(10_000_000)');
const pending = prepared.startStream();
while (pending.runTask() !== DuckDBPendingResultState.RESULT_READY) {
  console.log('not ready');
  await sleep(1);
}
console.log('ready');
const result = await pending.getResult();
// ...
```

Equivalently, using `startStreamThenRead`:

```ts
const reader = await connection.startStreamThenRead(sql);
```

### Low-Level Bindings Access

Members whose doc comments start with "Low-level" take or expose
handles from `@duckdb/node-bindings`, the C API layer this package is
built on. They let you mix the two, for example to call a bindings
function the API doesn't wrap.

```ts
import duckdb from '@duckdb/node-bindings';
import { DuckDBDataChunk, INTEGER } from '@duckdb/node-api';

// API to bindings: read an object's handle.
const chunk = DuckDBDataChunk.create([INTEGER], 3);
duckdb.data_chunk_get_column_count(chunk.chunk); // 1

// Bindings to API: wrap a handle.
const raw = duckdb.create_data_chunk([
  duckdb.create_logical_type(duckdb.Type.VARCHAR),
]);
new DuckDBDataChunk(raw).columnCount; // 1
```

What to know before using them:

- A handle read from an API object still belongs to that object. Don't
  destroy it. It's valid as long as the object is; a handle from a
  callback is valid only during the callback.
- An API object may cache state derived from its handle, and changing
  the handle through the bindings can leave that state stale. For
  example, a data chunk caches its column vectors: after changing its
  size with `data_chunk_set_size`, wrap the chunk again, or set
  `rowCount` through the API instead.
- To read or write a native data chunk's vectors through the API, wrap
  the chunk with `new DuckDBDataChunk(chunk)` and use
  `getColumnVector`. A native vector outside a chunk can't be wrapped.
- Bindings calls skip the API's checks and conversions.

### Ways to run SQL

```ts
// Run to completion but don't yet retrieve any rows.
// Optionally take values to bind to SQL parameters,
// and (optionally) types of those parameters,
// either as an array (for positional parameters),
// or an object keyed by parameter name.
const result = await connection.run(sql);
const result = await connection.run(sql, values);
const result = await connection.run(sql, values, types);

// Run to completion but don't yet retrieve any rows.
// Wrap in a DuckDBDataReader for convenient data retrieval.
const reader = await connection.runAndRead(sql);
const reader = await connection.runAndRead(sql, values);
const reader = await connection.runAndRead(sql, values, types);

// Run to completion, wrap in a reader, and read all rows.
const reader = await connection.runAndReadAll(sql);
const reader = await connection.runAndReadAll(sql, values);
const reader = await connection.runAndReadAll(sql, values, types);

// Run to completion, wrap in a reader, and read at least
// the given number of rows. (Rows are read in chunks, so more than
// the target may be read.)
const reader = await connection.runAndReadUntil(sql, targetRowCount);
const reader =
  await connection.runAndReadAll(sql, targetRowCount, values);
const reader =
  await connection.runAndReadAll(sql, targetRowCount, values, types);

// Create a streaming result and don't yet retrieve any rows.
const result = await connection.stream(sql);
const result = await connection.stream(sql, values);
const result = await connection.stream(sql, values, types);

// Create a streaming result and don't yet retrieve any rows.
// Wrap in a DuckDBDataReader for convenient data retrieval.
const reader = await connection.streamAndRead(sql);
const reader = await connection.streamAndRead(sql, values);
const reader = await connection.streamAndRead(sql, values, types);

// Create a streaming result, wrap in a reader, and read all rows.
const reader = await connection.streamAndReadAll(sql);
const reader = await connection.streamAndReadAll(sql, values);
const reader = await connection.streamAndReadAll(sql, values, types);

// Create a streaming result, wrap in a reader, and read at least
// the given number of rows.
const reader = await connection.streamAndReadUntil(sql, targetRowCount);
const reader =
  await connection.streamAndReadUntil(sql, targetRowCount, values);
const reader = await connection.streamAndReadUntil(
  sql, targetRowCount, values, types
);

// Prepared Statements

// Prepare a possibly-parametered SQL statement to run later.
const prepared = await connection.prepare(sql);

// Bind values to the parameters.
prepared.bind(values);
prepared.bind(values, types);

// Run the prepared statement. These mirror the methods on the
// connection.
const result = prepared.run();

const reader = prepared.runAndRead();
const reader = prepared.runAndReadAll();
const reader = prepared.runAndReadUntil(targetRowCount);

const result = prepared.stream();

const reader = prepared.streamAndRead();
const reader = prepared.streamAndReadAll();
const reader = prepared.streamAndReadUntil(targetRowCount);

// Pending Results

// Create a pending result.
const pending = await connection.start(sql);
const pending = await connection.start(sql, values);
const pending = await connection.start(sql, values, types);

// The methods beginning with "startThenRead" provide some, but not
// full, cooperative multithreading. They use pending results to split
// processing into short tasks, but they fully materialize the result,
// which can take some time (and memory). For full cooperative
// multithreading, see the "startStreamThenRead" methods below.
const reader = await connection.startThenRead(sql);
const reader = await connection.startThenRead(sql, values);
const reader = await connection.startThenRead(sql, values, types);

const reader = await connection.startThenReadAll(sql);
const reader = await connection.startThenReadAll(sql, values);
const reader = await connection.startThenReadAll(sql, values, types);

const reader = await connection.startThenReadUntil(sql, targetRowCount);
const reader =
  await connection.startThenReadUntil(sql, targetRowCount, values);
const reader = await connection.startThenReadUntil(
  sql, targetRowCount, values, types
);

// Create a pending, streaming result.
const pending = await connection.startStream(sql);
const pending = await connection.startStream(sql, values);
const pending = await connection.startStream(sql, values, types);

// The methods beginning with "startStreamThenRead" are the best options
// for cooperative multithreading. By creating a streaming result, they
// prevent the result from being fully materialized. By using a pending
// result, they split processing into short tasks, preventing any single
// task from occupying a thread for too long.
const reader = await connection.startStreamThenRead(sql);
const reader = await connection.startStreamThenRead(sql, values);
const reader = await connection.startStreamThenRead(sql, values, types);

const reader = await connection.startStreamThenReadAll(sql);
const reader = await connection.startStreamThenReadAll(sql, values);
const reader =
  await connection.startStreamThenReadAll(sql, values, types);

const reader =
  await connection.startStreamThenReadUntil(sql, targetRowCount);
const reader = await connection.startStreamThenReadUntil(
  sql, targetRowCount, values
);
const reader = await connection.startStreamThenReadUntil(
  sql, targetRowCount, values, types);

// Create a pending result from a prepared statement.
const pending = await prepared.start();
const pending = await prepared.startStream();

while (pending.runTask() !== DuckDBPendingResultState.RESULT_READY) {
  // optionally sleep or do other work between tasks
}

// Or, run tasks (cooperatively) until the result is ready.
await pending.runAllTasks();

// Retrieve the result. If not yet READY, will run until it is.
const result = await pending.getResult();

const reader = await pending.read();
const reader = await pending.readAll();
const reader = await pending.readUntil(targetRowCount);
```

### Ways to get result data

```ts
// From a result

// Asynchronously retrieve data for all rows:
const columns = await result.getColumns();
const columnsJS = await result.getColumnsJS();
const columnsJson = await result.getColumnsJson();
const columnsObject = await result.getColumnsObject();
const columnsObjectJS = await result.getColumnsObjectJS();
const columnsObjectJson = await result.getColumnsObjectJson();
const rows = await result.getRows();
const rowsJS = await result.getRowsJS();
const rowsJson = await result.getRowsJson();
const rowObjects = await result.getRowObjects();
const rowObjectsJS = await result.getRowObjectsJS();
const rowObjectsJson = await result.getRowObjectsJson();

// Asynchronous iterators can be used to retrieve partial data:
for await (const chunk of result) {
  // ...
}

// Each chunk can be converted to rows:
for await (const rows of result.yieldRows()) {
  // ...
}
// See also variations of "yieldRow" for returning row objects
// (instead of row arrays), and with JS, JSON, or custom conversion.

// From a reader

// First, (asynchronously) read some rows:
await reader.readAll();
// or:
await reader.readUntil(targetRowCount);

// Then, (synchronously) get result data for the rows read:
const columns = reader.getColumns();
const columnsJS = reader.getColumnsJS();
const columnsJson = reader.getColumnsJson();
const columnsObject = reader.getColumnsObject();
const columnsObjectJS = reader.getColumnsObjectJS();
const columnsObjectJson = reader.getColumnsObjectJson();
const rows = reader.getRows();
const rowsJS = reader.getRowsJS();
const rowsJson = reader.getRowsJson();
const rowObjects = reader.getRowObjects();
const rowObjectsJS = reader.getRowObjectsJS();
const rowObjectsJson = reader.getRowObjectsJson();

// Individual values can also be read directly:
const value = reader.value(columnIndex, rowIndex);

// Using chunks

// If desired, one or more chunks can be fetched from a result:
const chunk = await result.fetchChunk();
const chunks = await result.fetchAllChunks();

// And then data can be retrieved from each chunk:
const columnValues = chunk.getColumnValues(columnIndex);
const columns = chunk.getColumns();
const rowValues = chunk.getRowValues(rowIndex);
const rows = chunk.getRows();

// Or, values can be visited:
chunk.visitColumnValues(columnIndex,
  (value, rowIndex, columnIndex, type) => { /* ... */ }
);
chunk.visitColumns((column, columnIndex, type) => { /* ... */ });
chunk.visitColumnMajor(
  (value, rowIndex, columnIndex, type) => { /* ... */ }
);
chunk.visitRowValues(rowIndex,
  (value, rowIndex, columnIndex, type) => { /* ... */ }
);
chunk.visitRows((row, rowIndex) => { /* ... */ });
chunk.visitRowMajor(
  (value, rowIndex, columnIndex, type) => { /* ... */ }
);

// Or converted:
// The `converter` argument implements `DuckDBValueConverter`,
// which has the single method convertValue(value, type).
const columnValues = chunk.convertColumnValues(columnIndex, converter);
const columns = chunk.convertColumns(converter);
const rowValues = chunk.convertRowValues(rowIndex, converter);
const rows = chunk.convertRows(converter);

// The reader abstracts these low-level chunk manipulations
// and is recommended for most cases.
```

## Custom log storage

Create a `DuckDBLogStorage` with a `name` and `writeLogEntry` callback,
register it with `instance.registerLogStorage(storage)`, and select it with
`SET logging_sink = 'your_storage_name'` after enabling logging with
`SET enable_logging = true`.

Callbacks run later on the JavaScript event loop, including logs from
synchronous database operations. Wait for delivery when observing entries;
completion of a database operation does not guarantee its logs have
arrived. Queued entries retain the callback and extra data after storage or
database closure, but are discarded during Node environment shutdown.
Exceptions thrown by log callbacks are swallowed; handle errors inside the
callback if needed.

The callback must not perform database work that itself generates logs. For
example, appending each entry to a table generates new log entries and
causes an endless loop of callbacks.
