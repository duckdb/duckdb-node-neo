import { DuckDBDataChunk } from './DuckDBDataChunk';
import { setProperty } from './objectProperties';
import { DuckDBValue } from './values';

export function getColumnsObjectFromChunks(
  chunks: readonly DuckDBDataChunk[],
  columnNames: readonly string[]
): Record<string, DuckDBValue[]> {
  const columnsObject: Record<string, DuckDBValue[]> = {};
  for (const columnName of columnNames) {
    setProperty(columnsObject, columnName, []);
  }
  for (const chunk of chunks) {
    chunk.appendToColumnsObject(columnNames, columnsObject);
  }
  return columnsObject;
}
