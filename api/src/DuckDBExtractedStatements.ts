import duckdb from '@duckdb/node-bindings';
import type { DuckDBConnection } from './DuckDBConnection';
import { DuckDBPreparedStatement } from './DuckDBPreparedStatement';
import { DuckDBPreparedStatementCollection } from './DuckDBPreparedStatementCollection';

export class DuckDBExtractedStatements {
  /** The connection the statements were extracted on. */
  public readonly connection: DuckDBConnection;
  private readonly extracted_statements: duckdb.ExtractedStatements;
  private readonly statement_count: number;
  private readonly preparedStatements?: DuckDBPreparedStatementCollection;
  /**
   * Low-level: wraps node-bindings `ExtractedStatements` from `connection`;
   * `statement_count` is reported as `count`.
   */
  constructor(
    connection: DuckDBConnection,
    extracted_statements: duckdb.ExtractedStatements,
    statement_count: number,
    preparedStatements?: DuckDBPreparedStatementCollection
  ) {
    this.connection = connection;
    this.extracted_statements = extracted_statements;
    this.statement_count = statement_count;
    this.preparedStatements = preparedStatements;
  }
  public get count(): number {
    return this.statement_count;
  }
  public async prepare(index: number): Promise<DuckDBPreparedStatement> {
    const prepared = new DuckDBPreparedStatement(
      await duckdb.prepare_extracted_statement(
        this.connection.connection,
        this.extracted_statements,
        index
      )
    );
    if (this.preparedStatements) {
      this.preparedStatements.add(prepared);
    }
    return prepared;
  }
}
