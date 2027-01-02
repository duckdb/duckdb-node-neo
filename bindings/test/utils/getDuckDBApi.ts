import duckdb from '@duckdb/node-bindings';
import { getConfigOption } from './getConfigOption';

/** Returns the duckdb_api setting of the database. */
export function getDuckDBApi(db: duckdb.Database): Promise<string> {
  return getConfigOption(db, 'duckdb_api');
}
