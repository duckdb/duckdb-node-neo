import { DuckDBCatalogEntry } from './DuckDBCatalogEntry';
import { CatalogEntryType } from './enums';

export class DuckDBCatalog {
  private readonly lookUpEntry: (
    type: CatalogEntryType,
    schemaName: string,
    entryName: string,
  ) => DuckDBCatalogEntry | null;

  /**
   * Backend type name copied when this catalog is acquired. Remains readable
   * after COMMIT, ROLLBACK, DETACH, or disconnect.
   */
  public readonly typeName: string;

  /**
   * Catalogs come from `DuckDBClientContext.getCatalog`. `getEntry` calls
   * `lookUpEntry`.
   */
  constructor(
    typeName: string,
    lookUpEntry: (
      type: CatalogEntryType,
      schemaName: string,
      entryName: string,
    ) => DuckDBCatalogEntry | null,
  ) {
    this.typeName = typeName;
    this.lookUpEntry = lookUpEntry;
  }

  /**
   * Looks up an entry and copies its name and type into a metadata snapshot.
   *
   * Each lookup finds this catalog by name again, so it uses whichever
   * database is attached under that name now. Throws if the connection is
   * disconnected, if no transaction is active, or if no catalog has the name,
   * such as after DETACH.
   *
   * For a catalog from a scalar or table function callback's client context,
   * look up synchronously within that callback. Store returned snapshots in
   * bind data for later callbacks.
   *
   * Returns null if the schema or entry does not exist. Snapshots stay
   * readable afterward and do not track later changes.
   */
  public getEntry(
    type: CatalogEntryType,
    schemaName: string,
    entryName: string
  ): DuckDBCatalogEntry | null {
    return this.lookUpEntry(type, schemaName, entryName);
  }
}
