import duckdb from '@duckdb/node-bindings';
import type { DuckDBConnection } from './DuckDBConnection';
import { DuckDBPreparedStatement } from './DuckDBPreparedStatement';

export class DuckDBExtractedStatements {
  /** The connection the statements were extracted on. */
  public readonly connection: DuckDBConnection;
  private readonly extracted_statements: duckdb.ExtractedStatements;
  private readonly statement_count: number;
  private readonly preparedIndexes = new Set<number>();
  /**
   * Low-level: wraps node-bindings `ExtractedStatements` from `connection`;
   * `statement_count` is reported as `count`.
   */
  constructor(
    connection: DuckDBConnection,
    extracted_statements: duckdb.ExtractedStatements,
    statement_count: number
  ) {
    this.connection = connection;
    this.extracted_statements = extracted_statements;
    this.statement_count = statement_count;
  }
  public get count(): number {
    return this.statement_count;
  }
  /**
   * Each statement can be prepared once, whether or not that succeeds. To
   * prepare one again, extract the statements again.
   */
  public async prepare(index: number): Promise<DuckDBPreparedStatement> {
    if (index >= this.statement_count) {
      throw new RangeError(
        `statement index ${index} is out of range (count: ${this.statement_count})`
      );
    }
    if (this.preparedIndexes.has(index)) {
      throw new Error(`statement ${index} has already been prepared`);
    }
    const preparedPromise = duckdb.prepare_extracted_statement(
      this.connection.connection,
      this.extracted_statements,
      index
    );
    this.preparedIndexes.add(index);
    const prepared = new DuckDBPreparedStatement(await preparedPromise);
    this.connection.trackPreparedStatement(prepared);
    return prepared;
  }
}
