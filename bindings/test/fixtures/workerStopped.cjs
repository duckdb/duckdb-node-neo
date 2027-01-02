// Stops a Worker while it is using the bindings, then checks that this process
// can carry on. Without the handling of a stopping env, these abort the process,
// or leak what the operation in flight created.
//
// Run as: node workerStopped.cjs <scenario>, with the bindings package
// resolvable from the working directory. The scenarios are:
//   <operation>       the Worker is stopped with that operation in flight,
//                     first by terminate(), then by its own process.exit()
//                     Detects a leak that keeps the database open
//   result_memory     terminated during queries with large results. Detects
//                     leaked results
//   load              terminated while it loads the addon
//   sync_calls        terminated while it makes only synchronous calls
//   callback          stopped, both ways, during a query that calls a JS function
//   thrown_value      stopped, both ways, while a value thrown by a JS function is
//                     converted to a string
//   thrown_values     terminated while a JS function keeps failing queries
//   main_exit         this process exits, with code 7, during a Worker's query
//   read <file>       used by the above: reads the file from another process

const { spawnSync } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Worker, isMainThread, parentPort, workerData } = require('node:worker_threads');

// The load scenario's Worker requires this itself, once it has said so.
const duckdb = workerData?.scenario === 'load' ? undefined : require('@duckdb/node-bindings');

const slowQuery = 'select sum(sqrt(range)) from range(10000000)';
const resultQuery = 'select range from range(100000)';

// Each starts operations on a new database file, and resolves with their
// promises in an array, so that they are not awaited.
const operations = {
  async open(file) {
    return [duckdb.open(file)];
  },
  async open_with_config(file) {
    return [duckdb.open(file, createConfig())];
  },
  async get_or_create_from_cache(file) {
    return [duckdb.get_or_create_from_cache(duckdb.create_instance_cache(), file)];
  },
  async get_or_create_from_cache_with_config(file) {
    return [duckdb.get_or_create_from_cache(duckdb.create_instance_cache(), file, createConfig())];
  },
  async connect(file) {
    return [duckdb.connect(await duckdb.open(file))];
  },
  async query(file) {
    const connection = await connect(file);
    return [duckdb.query(connection, slowQuery)];
  },
  async failing_query(file) {
    const connection = await connect(file);
    return [duckdb.query(connection, 'select * from missing')];
  },
  async prepare(file) {
    const connection = await connect(file);
    return [duckdb.prepare(connection, slowQuery)];
  },
  async extract_statements(file) {
    const connection = await connect(file);
    return [duckdb.extract_statements(connection, 'select 1; select 2')];
  },
  async prepare_extracted_statement(file) {
    const connection = await connect(file);
    const { extracted_statements } = await duckdb.extract_statements(connection, 'select 1; select 2');
    return [duckdb.prepare_extracted_statement(connection, extracted_statements, 0)];
  },
  async execute_prepared(file) {
    const prepared = await duckdb.prepare(await connect(file), slowQuery);
    return [duckdb.execute_prepared(prepared)];
  },
  async execute_prepared_streaming(file) {
    const prepared = await duckdb.prepare(await connect(file), resultQuery);
    return [duckdb.execute_prepared_streaming(prepared)];
  },
  async execute_pending(file) {
    const prepared = await duckdb.prepare(await connect(file), slowQuery);
    return [duckdb.execute_pending(duckdb.pending_prepared(prepared))];
  },
  async fetch_chunk(file) {
    const prepared = await duckdb.prepare(await connect(file), resultQuery);
    return [duckdb.fetch_chunk(await duckdb.execute_prepared_streaming(prepared))];
  },
  // The disconnect and close are deferred until the query and connect are done.
  async deferred_close(file) {
    const db = await duckdb.open(file);
    const connection = await duckdb.connect(db);
    const ops = [duckdb.query(connection, slowQuery), duckdb.connect(db)];
    duckdb.disconnect_sync(connection);
    duckdb.close_sync(db);
    return ops;
  },
};

function createConfig() {
  const config = duckdb.create_config();
  duckdb.set_config(config, 'threads', '2');
  return config;
}

async function connect(file) {
  return duckdb.connect(await duckdb.open(file));
}

async function checkCanQuery(file) {
  const db = await duckdb.open(file);
  const connection = await duckdb.connect(db);
  const chunk = await duckdb.fetch_chunk(await duckdb.query(connection, 'select 1'));
  if (duckdb.data_chunk_get_size(chunk) !== 1) {
    throw new Error('expected one row');
  }
  duckdb.disconnect_sync(connection);
  duckdb.close_sync(db);
}

// Resolves with the exit code of a Worker. If terminateAfterMs is set, the
// Worker is terminated that long after its message, plus data.spinUs, which is
// spent spinning because timers are too coarse for it.
function runWorker(data, terminateAfterMs) {
  return new Promise((resolve, reject) => {
    const worker = new Worker(__filename, { workerData: data });
    worker.on('message', () => {
      const end = performance.now() + (data.spinUs ?? 0) / 1000;
      while (performance.now() < end);
      if (terminateAfterMs === 0) {
        worker.terminate();
      } else if (terminateAfterMs !== undefined) {
        setTimeout(() => worker.terminate(), terminateAfterMs);
      }
    });
    worker.on('error', reject);
    worker.on('exit', resolve);
  });
}

function expectCode(label, actual, expected) {
  if (actual !== expected) {
    throw new Error(`${label}: exited with code ${actual}, expected ${expected}`);
  }
}

// The codes of a Worker stopped by terminate() and by process.exit(3).
const terminatedCode = 1;
const exitedCode = 3;

async function runOperation(operation) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'duckdb-worker-stopped-'));
  try {
    for (const how of ['terminate', 'exit']) {
      const file = path.join(dir, `${how}.db`);
      const code = await runWorker({ scenario: 'operation', operation, how, file }, how === 'terminate' ? 0 : undefined);
      expectCode(`${operation}, ${how}`, code, how === 'terminate' ? terminatedCode : exitedCode);
      // DuckDB locks the file for its process, so another process can only open
      // it once the Worker's database is closed. Checked before this process
      // opens it, since closing it here can drop the lock.
      const child = spawnSync(process.execPath, [__filename, 'read', file], { encoding: 'utf8' });
      if (child.status !== 0) {
        throw new Error(`${operation}, ${how}: the database is still open: ${child.stderr}`);
      }
      await checkCanQuery(file);
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// Stops Workers at different points of something short.
async function runStoppedAtVariedPoints(scenario, count) {
  for (let i = 0; i < count; i++) {
    expectCode(scenario, await runWorker({ scenario, spinUs: (i % 30) * 50 }, 0), terminatedCode);
  }
  await checkCanQuery();
}

async function runResultMemory() {
  // Each result takes 80 MB, so 2000 MB if all leak. Without a leak this can
  // still grow by several hundred, which the allocator keeps.
  const count = 25;
  const limitMb = 1200;
  const before = process.memoryUsage().rss;
  for (let i = 0; i < count; i++) {
    expectCode('result_memory', await runWorker({ scenario: 'large_result' }, 0), terminatedCode);
  }
  const grownMb = (process.memoryUsage().rss - before) / 1e6;
  if (grownMb > limitMb) {
    throw new Error(`result_memory: grew by ${Math.round(grownMb)} MB`);
  }
  await checkCanQuery();
}

async function runCallback(scenario) {
  for (const how of ['terminate', 'exit']) {
    const code = await runWorker({ scenario, how }, how === 'terminate' ? 5 : undefined);
    expectCode(`${scenario}, ${how}`, code, how === 'terminate' ? terminatedCode : exitedCode);
  }
  await checkCanQuery();
}

// Registers js_func, which takes and returns a BIGINT.
function registerScalarFunction(connection, func) {
  const bigint = duckdb.create_logical_type(duckdb.Type.BIGINT);
  const scalar_function = duckdb.create_scalar_function();
  duckdb.scalar_function_set_name(scalar_function, 'js_func');
  duckdb.scalar_function_add_parameter(scalar_function, bigint);
  duckdb.scalar_function_set_return_type(scalar_function, bigint);
  duckdb.scalar_function_set_function(scalar_function, func);
  duckdb.register_scalar_function(connection, scalar_function);
}

const workerScenarios = {
  async operation({ operation, how, file }) {
    const ops = await operations[operation](file);
    // Nothing returns to the event loop from here, so the operation can only
    // complete once this Worker is being torn down.
    ops.forEach((op) => op.catch(() => {}));
    if (how === 'exit') {
      process.exit(exitedCode);
    }
    parentPort.postMessage('started');
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  },
  async load() {
    parentPort.postMessage('loading');
    require('@duckdb/node-bindings');
    setInterval(() => {}, 1000); // Until terminated.
  },
  async large_result() {
    const connection = await connect();
    duckdb.query(connection, 'select range from range(10000000)');
    parentPort.postMessage('started');
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  },
  async sync_calls() {
    parentPort.postMessage('started');
    for (;;) {
      const integer = duckdb.create_logical_type(duckdb.Type.INTEGER);
      const chunk = duckdb.create_data_chunk([integer]);
      duckdb.vector_get_column_type(duckdb.data_chunk_get_vector(chunk, 0));
    }
  },
  async callback({ how }) {
    const connection = await connect();
    let calls = 0;
    registerScalarFunction(connection, () => {
      if (++calls === 10) {
        if (how === 'exit') {
          process.exit(exitedCode);
        }
        parentPort.postMessage('started');
      }
    });
    // Never finishes on its own.
    await duckdb.query(connection, 'select sum(js_func(range)) from range(1000000000000)');
  },
  async thrown_value({ how }) {
    const connection = await connect();
    registerScalarFunction(connection, () => {
      throw {
        toString() {
          if (how === 'exit') {
            process.exit(exitedCode);
          }
          parentPort.postMessage('started');
          for (;;); // Until terminated.
        },
      };
    });
    await duckdb.query(connection, 'select js_func(1)');
  },
  async thrown_values() {
    const connection = await connect();
    registerScalarFunction(connection, () => {
      throw 'boom';
    });
    parentPort.postMessage('started');
    for (;;) {
      await duckdb.query(connection, 'select js_func(1)').catch(() => {});
    }
  },
  async slow_query() {
    const connection = await connect();
    duckdb.query(connection, slowQuery);
    parentPort.postMessage('started');
  },
};

function runMainExit() {
  const worker = new Worker(__filename, { workerData: { scenario: 'slow_query' } });
  worker.on('message', () => process.exit(7));
}

async function main() {
  const [scenario, file] = process.argv.slice(2);
  if (scenario === 'main_exit') {
    return runMainExit();
  }
  if (scenario === 'read') {
    return checkCanQuery(file);
  }
  if (scenario === 'load') {
    await runStoppedAtVariedPoints(scenario, 150);
  } else if (scenario === 'sync_calls' || scenario === 'thrown_values') {
    await runStoppedAtVariedPoints(scenario, 30);
  } else if (scenario === 'result_memory') {
    await runResultMemory();
  } else if (scenario === 'callback' || scenario === 'thrown_value') {
    await runCallback(scenario);
  } else if (operations[scenario]) {
    await runOperation(scenario);
  } else {
    throw new Error(`unknown scenario: ${scenario}`);
  }
  console.log('done');
}

if (isMainThread) {
  main().catch((e) => {
    console.error(e && e.stack ? e.stack : String(e));
    process.exit(1);
  });
} else {
  workerScenarios[workerData.scenario](workerData);
}
