import duckdb from '@duckdb/node-bindings';

/** Returns the duckdb_api setting of the database. */
export async function getDuckDBApi(db: duckdb.Database): Promise<string> {
  const connection = await duckdb.connect(db);
  try {
    const { value } = duckdb.client_context_get_config_option(
      duckdb.connection_get_client_context(connection),
      'duckdb_api',
    )!;
    return duckdb.get_varchar(value);
  } finally {
    duckdb.disconnect_sync(connection);
  }
}
