// Binds or clears a prepared statement's values while an execute is still
// reading them on the thread pool. Without the in-flight check, the writes race
// the worker: the process crashes, the execute rejects, or it reads a mix of
// old and new values.
//
// Run as: node bindWhileExecuting.cjs <scenario>, with the bindings package
// resolvable from the working directory.

const duckdb = require('@duckdb/node-bindings');

const scenario = process.argv[2];

// Enough to fail every run without the fix, and quick with it.
const iterations = 100;
const rebindsPerExecute = 20;
const paramCount = 40;

// The concatenation of every parameter: its total length, and how much of it
// is not 'x'. Each parameter i is bound to 'x' repeated i times, so a
// consistent execute reads expectedLength and 0.
const params = [];
for (let i = 1; i <= paramCount; i++) {
  params.push(`$${i}::varchar`);
}
const sql = `with t as (select ${params.join(' || ')} as s)
  select length(s)::bigint, length(replace(s, 'x', ''))::bigint from t`;
const expectedLength = (paramCount * (paramCount + 1)) / 2;

function bindAll(prepared, char, extra) {
  for (let i = 1; i <= paramCount; i++) {
    duckdb.bind_varchar(prepared, i, char.repeat(i + extra));
  }
}

function readBigInt(chunk, column) {
  const data = duckdb.vector_get_data(duckdb.data_chunk_get_vector(chunk, column), 8);
  return Number(new BigInt64Array(data.buffer, data.byteOffset, 1)[0]);
}

// Returns a failure message, or null.
async function checkValues(label, result) {
  const chunk = await duckdb.fetch_chunk(result);
  const length = readBigInt(chunk, 0);
  const other = readBigInt(chunk, 1);
  duckdb.destroy_result_sync(result);
  if (length !== expectedLength || other !== 0) {
    return `${label}: read length ${length} with ${other} not 'x', expected ${expectedLength} and 0`;
  }
  return null;
}

// Failures are collected rather than thrown, so that without the fix the loop
// keeps racing (and usually crashes) instead of stopping at the first one.
async function run(withClear) {
  const db = await duckdb.open();
  const connection = await duckdb.connect(db);
  const failures = [];
  for (let n = 0; n < iterations; n++) {
    const prepared = await duckdb.prepare(connection, sql);
    bindAll(prepared, 'x', 0);
    // A streaming result stays open on the connection, so run one at a time.
    const op = n % 2 === 0 ? duckdb.execute_prepared(prepared) : duckdb.execute_prepared_streaming(prepared);
    const settled = Promise.allSettled([op]);
    for (let k = 0; k < rebindsPerExecute; k++) {
      for (const write of [
        ...(withClear ? [() => duckdb.clear_bindings(prepared)] : []),
        () => bindAll(prepared, 'y', k),
      ]) {
        try {
          write();
          failures.push(`execute ${n}: a write did not throw`);
        } catch (e) {
          if (e.message !== 'Prepared statement is executing') {
            failures.push(`execute ${n}: a write threw "${e.message}"`);
          }
        }
      }
    }
    const [outcome] = await settled;
    if (outcome.status === 'rejected') {
      failures.push(`execute ${n}: rejected with "${outcome.reason.message}"`);
    } else {
      failures.push(await checkValues(`execute ${n}`, outcome.value));
    }
    // Once the execute resolves, the statement can be rebound and run again.
    duckdb.clear_bindings(prepared);
    bindAll(prepared, 'x', 0);
    failures.push(await checkValues(`rerun ${n}`, await duckdb.execute_prepared(prepared)));
    duckdb.destroy_prepare_sync(prepared);
  }
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
  const failed = failures.filter((failure) => failure !== null);
  if (failed.length > 0) {
    throw new Error(`${failed.length} failures, first: ${failed[0]}`);
  }
}

const scenarios = {
  clear_and_rebind: () => run(true),
  rebind: () => run(false),
};

const runScenario = scenarios[scenario];
if (!runScenario) {
  console.error(`unknown scenario: ${scenario}`);
  process.exit(2);
}
runScenario()
  .then(() => {
    console.log('done');
  })
  .catch((e) => {
    console.error(e && e.stack ? e.stack : String(e));
    process.exit(1);
  });
