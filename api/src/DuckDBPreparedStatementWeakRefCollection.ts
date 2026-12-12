import { DuckDBPreparedStatement } from './DuckDBPreparedStatement';
import { DuckDBPreparedStatementCollection } from './DuckDBPreparedStatementCollection';
import { WeakRefCollection } from './WeakRefCollection';

export class DuckDBPreparedStatementWeakRefCollection
  implements DuckDBPreparedStatementCollection
{
  private readonly preparedStatements =
    new WeakRefCollection<DuckDBPreparedStatement>();
  public add(prepared: DuckDBPreparedStatement) {
    this.preparedStatements.add(prepared);
  }
  public destroySync() {
    for (const prepared of this.preparedStatements.takeAll()) {
      prepared.destroySync();
    }
  }
}
