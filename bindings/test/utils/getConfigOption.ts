import duckdb from '@duckdb/node-bindings';

/** Returns the value of a VARCHAR setting of the database. */
export async function getConfigOption(
  db: duckdb.Database,
  name: string,
): Promise<string> {
  const connection = await duckdb.connect(db);
  try {
    const { value } = duckdb.client_context_get_config_option(
      duckdb.connection_get_client_context(connection),
      name,
    )!;
    return duckdb.get_varchar(value);
  } finally {
    duckdb.disconnect_sync(connection);
  }
}
