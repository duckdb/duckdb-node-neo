import duckdb from '@duckdb/node-bindings';
import { DuckDBAppender } from './DuckDBAppender';
import { DuckDBClientContext } from './DuckDBClientContext';
import {
  DuckDBConfigOption,
  DuckDBConfigOptionSetting,
} from './DuckDBConfigOption';
import { DuckDBCopyFunction } from './DuckDBCopyFunction';
import { DuckDBExtractedStatements } from './DuckDBExtractedStatements';
import { DuckDBFileSystem } from './DuckDBFileSystem';
import { DuckDBInstance } from './DuckDBInstance';
import { DuckDBMaterializedResult } from './DuckDBMaterializedResult';
import { DuckDBPendingResult } from './DuckDBPendingResult';
import { DuckDBPreparedStatement } from './DuckDBPreparedStatement';
import { DuckDBReadyPendingResult } from './DuckDBReadyPendingResult';
import { DuckDBResult } from './DuckDBResult';
import { DuckDBResultReader } from './DuckDBResultReader';
import { DuckDBScalarFunction } from './DuckDBScalarFunction';
import { DuckDBTableFunction } from './DuckDBTableFunction';
import { DuckDBType } from './DuckDBType';
import { DuckDBValue } from './values';
import { WeakRefCollection } from './WeakRefCollection';

export class DuckDBConnection {
  /**
   * Low-level: the node-bindings `Connection`. Disconnect with
   * `disconnectSync` rather than the bindings, so this object knows.
   */
  public readonly connection: duckdb.Connection;
  private readonly preparedStatements =
    new WeakRefCollection<DuckDBPreparedStatement>();
  /** The instance this connection was opened from. */
  public readonly instance: DuckDBInstance;
  private disconnected = false;
  private cachedClientContext: DuckDBClientContext | undefined;
  /** Low-level: wraps a node-bindings `Connection` opened from `instance`. */
  constructor(connection: duckdb.Connection, instance: DuckDBInstance) {
    this.connection = connection;
    this.instance = instance;
  }
  public static async create(
    instance?: DuckDBInstance
  ): Promise<DuckDBConnection> {
    if (instance) {
      return instance.connect();
    }
    return (await DuckDBInstance.fromCache()).connect();
  }
  /** Same as disconnectSync. */
  public closeSync() {
    this.disconnectSync();
  }
  public disconnectSync() {
    this.disconnected = true;
    for (const prepared of this.preparedStatements.takeAll()) {
      prepared.destroySync();
    }
    duckdb.disconnect_sync(this.connection);
  }
  /** Same as disconnectSync; lets `using` disconnect the connection. */
  public [Symbol.dispose]() {
    this.disconnectSync();
  }
  public get clientContext(): DuckDBClientContext {
    return this.getClientContext();
  }
  /**
   * Returns the same object on every call. Throws once the connection is
   * disconnected.
   */
  public getClientContext(): DuckDBClientContext {
    // A cached client context makes no native call, so check here.
    this.assertConnected();
    this.cachedClientContext ??= new DuckDBClientContext(
      duckdb.connection_get_client_context(this.connection),
      this,
    );
    return this.cachedClientContext;
  }
  /** Throws if `disconnectSync` has been called. */
  public assertConnected() {
    if (this.disconnected) {
      throw new Error('Connection disconnected');
    }
  }
  public interrupt() {
    duckdb.interrupt(this.connection);
  }
  public get progress(): duckdb.QueryProgress {
    return duckdb.query_progress(this.connection);
  }
  public async run(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBMaterializedResult> {
    if (values) {
      const prepared = await this.runUntilLast(sql);
      if (!prepared) {
        return this.runNoStatements(sql, values);
      }
      try {
        prepared.bind(values, types);
        const result = await prepared.run();
        return result;
      } finally {
        prepared.destroySync();
      }
    } else {
      return new DuckDBMaterializedResult(
        await duckdb.query(this.connection, sql)
      );
    }
  }
  public async runAndRead(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    return new DuckDBResultReader(await this.run(sql, values, types));
  }
  public async runAndReadAll(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.runAndRead(sql, values, types);
    await reader.readAll();
    return reader;
  }
  public async runAndReadUntil(
    sql: string,
    targetRowCount: number,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.runAndRead(sql, values, types);
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public async stream(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResult> {
    const prepared = await this.runUntilLast(sql);
    if (!prepared) {
      return this.runNoStatements(sql, values);
    }
    try {
      if (values) {
        prepared.bind(values, types);
      }
      const result = await prepared.stream();
      return result;
    } finally {
      prepared.destroySync();
    }
  }
  public async streamAndRead(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    return new DuckDBResultReader(await this.stream(sql, values, types));
  }
  public async streamAndReadAll(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.streamAndRead(sql, values, types);
    await reader.readAll();
    return reader;
  }
  public async streamAndReadUntil(
    sql: string,
    targetRowCount: number,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.streamAndRead(sql, values, types);
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public async start(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBPendingResult> {
    const prepared = await this.runUntilLast(sql);
    if (!prepared) {
      return new DuckDBReadyPendingResult(
        await this.runNoStatements(sql, values)
      );
    }
    try {
      if (values) {
        prepared.bind(values, types);
      }
      return prepared.start();
    } finally {
      prepared.destroySync();
    }
  }
  public async startThenRead(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const pending = await this.start(sql, values, types);
    await pending.runAllTasks();
    return new DuckDBResultReader(await pending.getResult());
  }
  public async startThenReadAll(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.startThenRead(sql, values, types);
    await reader.readAll();
    return reader;
  }
  public async startThenReadUntil(
    sql: string,
    targetRowCount: number,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.startThenRead(sql, values, types);
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public async startStream(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBPendingResult> {
    const prepared = await this.runUntilLast(sql);
    if (!prepared) {
      return new DuckDBReadyPendingResult(
        await this.runNoStatements(sql, values)
      );
    }
    try {
      if (values) {
        prepared.bind(values, types);
      }
      return prepared.startStream();
    } finally {
      prepared.destroySync();
    }
  }
  public async startStreamThenRead(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const pending = await this.startStream(sql, values, types);
    await pending.runAllTasks();
    return new DuckDBResultReader(await pending.getResult());
  }
  public async startStreamThenReadAll(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.startStreamThenRead(sql, values, types);
    await reader.readAll();
    return reader;
  }
  public async startStreamThenReadUntil(
    sql: string,
    targetRowCount: number,
    values?: DuckDBValue[] | Record<string, DuckDBValue>,
    types?: DuckDBType[] | Record<string, DuckDBType | undefined>
  ): Promise<DuckDBResultReader> {
    const reader = await this.startStreamThenRead(sql, values, types);
    await reader.readUntil(targetRowCount);
    return reader;
  }
  public async prepare(sql: string): Promise<DuckDBPreparedStatement> {
    const prepared = await this.createPrepared(sql);
    this.trackPreparedStatement(prepared);
    return prepared;
  }
  /**
   * Destroys `prepared` when this connection disconnects. Statements from
   * `prepare` and `extractStatements` are tracked already. If the connection
   * is already disconnected, destroys `prepared` now and throws.
   */
  public trackPreparedStatement(prepared: DuckDBPreparedStatement) {
    if (this.disconnected) {
      prepared.destroySync();
      throw new Error('Connection disconnected');
    }
    this.preparedStatements.add(prepared);
  }
  private async createPrepared(sql: string): Promise<DuckDBPreparedStatement> {
    return new DuckDBPreparedStatement(
      await duckdb.prepare(this.connection, sql)
    );
  }
  /**
   * Resolves with a `count` of 0 if `sql` has no statements, for example if it
   * is empty or only comments. Rejects if `sql` has a syntax error.
   */
  public async extractStatements(
    sql: string
  ): Promise<DuckDBExtractedStatements> {
    const { extracted_statements, statement_count } =
      await duckdb.extract_statements(this.connection, sql);
    if (statement_count === 0) {
      const error = duckdb.extract_statements_error(extracted_statements);
      if (error) {
        throw new Error(`Failed to extract statements: ${error}`);
      }
    }
    return new DuckDBExtractedStatements(
      this,
      extracted_statements,
      statement_count
    );
  }
  /**
   * Runs all but the last statement, and prepares the last one. Returns
   * undefined if `sql` has no statements.
   */
  private async runUntilLast(
    sql: string
  ): Promise<DuckDBPreparedStatement | undefined> {
    const extractedStatements = await this.extractStatements(sql);
    const statementCount = extractedStatements.count;
    if (statementCount === 0) {
      return undefined;
    }
    if (statementCount > 1) {
      for (let i = 0; i < statementCount - 1; i++) {
        const prepared = await extractedStatements.prepare(i);
        try {
          await prepared.run();
        } finally {
          prepared.destroySync();
        }
      }
    }
    return extractedStatements.prepare(statementCount - 1);
  }
  /**
   * Returns the empty result DuckDB gives for SQL with no statements. Throws if
   * there are values, since there is nothing to bind them to.
   */
  private async runNoStatements(
    sql: string,
    values?: DuckDBValue[] | Record<string, DuckDBValue>
  ): Promise<DuckDBMaterializedResult> {
    if (values && Object.keys(values).length > 0) {
      throw new Error('Cannot bind values: the SQL has no statements');
    }
    return this.run(sql);
  }
  public getTableNames(query: string, qualified: boolean): readonly string[] {
    const names: string[] = [];
    const list_value = duckdb.get_table_names(
      this.connection,
      query,
      qualified
    );
    const count = duckdb.get_list_size(list_value);
    for (let i = 0; i < count; i++) {
      const varchar_value = duckdb.get_list_child(list_value, i);
      const name = duckdb.get_varchar(varchar_value);
      names.push(name);
    }
    names.sort();
    return names;
  }
  public async createAppender(
    table: string,
    schema?: string | null,
    catalog?: string | null
  ): Promise<DuckDBAppender> {
    return new DuckDBAppender(
      this,
      duckdb.appender_create_ext(
        this.connection,
        catalog ?? null,
        schema ?? null,
        table
      )
    );
  }
  public registerTableFunction(tableFunction: DuckDBTableFunction) {
    duckdb.register_table_function(
      this.connection,
      tableFunction.table_function
    );
  }
  public registerScalarFunction(scalarFunction: DuckDBScalarFunction) {
    duckdb.register_scalar_function(
      this.connection,
      scalarFunction.scalar_function
    );
  }
  /**
   * Throws if the function has no name, or has neither a sink nor a COPY
   * FROM table function. Does nothing if the name is already a format,
   * even a built-in one such as `csv`.
   */
  public registerCopyFunction(copyFunction: DuckDBCopyFunction) {
    duckdb.register_copy_function(
      this.connection,
      copyFunction.copy_function
    );
  }
  /**
   * Adds the option as a setting of the instance. Throws if the option has no
   * name, has neither a type nor a default value, or has the name of another
   * registered option. A built-in setting's name is accepted, but then `SET`
   * changes the built-in setting while reads return the new option.
   */
  public registerConfigOption(option: DuckDBConfigOption) {
    duckdb.register_config_option(this.connection, option.config_option);
  }
  /** Same as `clientContext.getConfigOption`. */
  public getConfigOption(name: string): DuckDBConfigOptionSetting | null {
    return this.getClientContext().getConfigOption(name);
  }
  public get fileSystem(): DuckDBFileSystem {
    return this.getFileSystem();
  }
  /** Same as `clientContext.getFileSystem`. */
  public getFileSystem(): DuckDBFileSystem {
    return this.getClientContext().getFileSystem();
  }
}
