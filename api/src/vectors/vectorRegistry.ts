import type duckdb from '@duckdb/node-bindings';
import type { DuckDBType } from '../DuckDBType';
import type { DuckDBValue } from '../values';
import type { DuckDBVector } from './DuckDBVector';

export type CreateDuckDBVectorFn = (
  vector: duckdb.Vector,
  itemCount: number,
  knownType?: DuckDBType
) => DuckDBVector<DuckDBValue>;

/**
 * Holds the concrete {@link createDuckDBVector} implementation, assigned by
 * ./createVector when the vectors module graph loads.
 *
 * This indirection lets the list, struct, array, and tuple vectors, which
 * wrap their child vectors, call the factory without importing
 * ./createVector, which imports every vector class. A direct import would
 * form a module-initialization cycle, which can throw at load time ("Cannot
 * access 'DuckDBVector' before initialization") regardless of when the
 * factory is actually called. This module is intentionally not re-exported
 * from the package barrel.
 */
export const vectorRegistry: { create?: CreateDuckDBVectorFn } = {};

/**
 * Wraps a native vector. `itemCount` is not checked against the vector, so
 * it must come from the vector's owner (a data chunk's size, a list's child
 * size); too large a count reads and writes outside the vector.
 */
export function createDuckDBVector(
  vector: duckdb.Vector,
  itemCount: number,
  knownType?: DuckDBType
): DuckDBVector {
  if (!vectorRegistry.create) {
    throw new Error('DuckDBVector factory has not been registered');
  }
  return vectorRegistry.create(vector, itemCount, knownType);
}
