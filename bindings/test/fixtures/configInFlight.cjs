// Uses a config while opens with it are in flight. If an open reads anything that
// belongs to the config on its worker thread, these can crash the process, or fail
// the open.
//
// Run as: node --expose-gc configInFlight.cjs <scenario>, with the bindings
// package resolvable from the working directory. The scenarios are, each for
// both open and get_or_create_from_cache:
//   share <function>    several opens at once with one config
//   set <function>      options are set right after the open starts
//   collect <function>  the config is garbage collected right after the open starts
//
// Each round uses a new config: on a config already used for an open, DuckDB has
// less left to move out.

const duckdb = require('@duckdb/node-bindings');

const [, , scenario, functionName] = process.argv;

const rounds = 50;

// Node's default, unless UV_THREADPOOL_SIZE is set.
const threadPoolSize = Number(process.env.UV_THREADPOOL_SIZE) || 4;

// Named in-memory databases, so that opens don't wait for files. Unnamed ones
// aren't cached.
const opens = {
  open: () => (config) => duckdb.open(':memory:', config),
  get_or_create_from_cache: () => {
    const cache = duckdb.create_instance_cache();
    let count = 0;
    return (config) => duckdb.get_or_create_from_cache(cache, `:memory:${count++}`, config);
  },
};

const tick = () => new Promise((resolve) => setImmediate(resolve));

async function checkOption(db, name, expected) {
  const connection = await duckdb.connect(db);
  const { value } = duckdb.client_context_get_config_option(
    duckdb.connection_get_client_context(connection),
    name,
  );
  const actual = duckdb.get_varchar(value);
  duckdb.disconnect_sync(connection);
  if (actual !== expected) {
    throw new Error(`${name}: got ${actual}, expected ${expected}`);
  }
}

function createConfig() {
  const config = duckdb.create_config();
  duckdb.set_config(config, 'custom_user_agent', 'first');
  return config;
}

const scenarios = {
  async share(open) {
    const config = createConfig();
    return Promise.all([1, 2, 3, 4].map(() => open(config)));
  },
  async set(open) {
    const config = createConfig();
    const opening = open(config);
    // An open that saw any of these would fail, as DuckDB doesn't know them.
    for (let i = 0; i < 2000; i++) {
      duckdb.set_config(config, `no_such_option_${i}`, 'x');
    }
    return [await opening];
  },
  async collect(open) {
    // Fill the thread pool, so that the open starts after its config is collected.
    const blockers = Array.from({ length: threadPoolSize }, () => duckdb.open(':memory:'));
    const opening = open(createConfig());
    gc();
    await tick();
    gc();
    (await Promise.all(blockers)).forEach((db) => duckdb.close_sync(db));
    return [await opening];
  },
};

async function main() {
  const open = opens[functionName]();
  for (let i = 0; i < rounds; i++) {
    const dbs = await scenarios[scenario](open);
    for (const db of dbs) {
      await checkOption(db, 'custom_user_agent', 'first');
      duckdb.close_sync(db);
    }
  }
  console.log('done');
}

main();
