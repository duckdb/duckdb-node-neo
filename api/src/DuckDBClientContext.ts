import duckdb from '@duckdb/node-bindings';
import { DuckDBCatalog } from './DuckDBCatalog';
import { DuckDBCatalogEntry } from './DuckDBCatalogEntry';
import { DuckDBConfigOptionSetting } from './DuckDBConfigOption';
import type { DuckDBConnection } from './DuckDBConnection';
import { DuckDBFileSystem } from './DuckDBFileSystem';
import { readValue } from './readValue';

/**
 * Its methods, and the catalogs and file systems it returns, throw once its
 * connection disconnects. A function callback's context belongs to the
 * connection running the query. It is unchecked if the function was
 * registered through more than one instance object, or the query runs
 * through another instance object for the same database, as from
 * `DuckDBInstance.fromCache`: use it only during the callback.
 */
export class DuckDBClientContext {
  /** Low-level: the node-bindings `ClientContext`. */
  public readonly client_context: duckdb.ClientContext;
  /**
   * The connection this context came from; undefined for a function
   * callback's context.
   */
  public readonly connection: DuckDBConnection | undefined;
  private cachedFileSystem: DuckDBFileSystem | undefined;

  /**
   * Low-level: wraps a node-bindings `ClientContext` from `connection`, if
   * any.
   */
  constructor(
    client_context: duckdb.ClientContext,
    connection?: DuckDBConnection,
  ) {
    this.client_context = client_context;
    this.connection = connection;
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
    const catalog = duckdb.client_context_get_catalog(
      this.client_context,
      name,
    );
    if (!catalog) {
      return null;
    }
    // The native catalog stays paired with this context, which the closure
    // also keeps reachable.
    return new DuckDBCatalog(
      duckdb.catalog_get_type_name(catalog),
      (type, schemaName, entryName) => {
        const entry = duckdb.catalog_get_entry(
          catalog,
          this.client_context,
          type,
          schemaName,
          entryName,
        );
        return entry
          ? new DuckDBCatalogEntry(
              duckdb.catalog_entry_get_name(entry),
              duckdb.catalog_entry_get_type(entry),
            )
          : null;
      },
    );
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
   * DuckDB's file system, as seen by this context's connection. Returns the
   * same object on every call.
   */
  public getFileSystem(): DuckDBFileSystem {
    // A cached file system makes no native call, so check here.
    this.connection?.assertConnected();
    this.cachedFileSystem ??= new DuckDBFileSystem(
      duckdb.client_context_get_file_system(this.client_context),
      this,
    );
    return this.cachedFileSystem;
  }

  public get connectionId(): number {
    return duckdb.client_context_get_connection_id(
      this.client_context,
    );
  }
}
