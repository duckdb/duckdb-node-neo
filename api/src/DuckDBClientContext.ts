import duckdb from '@duckdb/node-bindings';
import { DuckDBCatalog } from './DuckDBCatalog';
import { DuckDBConfigOptionSetting } from './DuckDBConfigOption';
import { DuckDBFileSystem } from './DuckDBFileSystem';
import { readValue } from './readValue';

export class DuckDBClientContext {
  private readonly client_context: duckdb.ClientContext;

  constructor(client_context: duckdb.ClientContext) {
    this.client_context = client_context;
  }

  /**
   * Retrieves a catalog by name within an active transaction, such as during
   * a registered function callback. Returns null if no transaction is active
   * or the catalog does not exist. The connection must remain open.
   *
   * Use the returned catalog's getEntry only within the transaction or callback
   * in which it was acquired. Its typeName is copied and remains readable
   * after that scope ends.
   */
  public getCatalog(name: string): DuckDBCatalog | null {
    const catalog = duckdb.client_context_get_catalog(this.client_context, name);
    return catalog ? new DuckDBCatalog(catalog, this.client_context) : null;
  }

  /**
   * Reads a registered or built-in setting, with the scope of its current
   * value. Returns null if no setting has this name, and also for a
   * registered option whose default is NULL, until it is `SET`.
   */
  public getConfigOption(name: string): DuckDBConfigOptionSetting | null {
    const result = duckdb.client_context_get_config_option(
      this.client_context,
      name,
    );
    return result
      ? { value: readValue(result.value), scope: result.scope }
      : null;
  }

  public get fileSystem(): DuckDBFileSystem {
    return this.getFileSystem();
  }
  /**
   * DuckDB's file system. Valid only while this context's connection is
   * open.
   */
  public getFileSystem(): DuckDBFileSystem {
    return new DuckDBFileSystem(
      duckdb.client_context_get_file_system(this.client_context),
    );
  }

  public get connectionId(): number {
    return duckdb.client_context_get_connection_id(this.client_context);
  }
}
