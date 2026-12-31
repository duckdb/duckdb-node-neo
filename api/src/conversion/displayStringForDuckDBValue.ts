import type { DuckDBValue } from '../values';
import { DuckDBArrayValue } from '../values/DuckDBArrayValue';
import { DuckDBDecimalValue } from '../values/DuckDBDecimalValue';
import { DuckDBListValue } from '../values/DuckDBListValue';
import { DuckDBMapValue } from '../values/DuckDBMapValue';
import { DuckDBStructValue } from '../values/DuckDBStructValue';
import { DuckDBTupleValue } from '../values/DuckDBTupleValue';
import { DuckDBUnionValue } from '../values/DuckDBUnionValue';
import { DuckDBVariantValue } from '../values/DuckDBVariantValue';

/**
 * Returns the text of a value inside a LIST, ARRAY, STRUCT, MAP, or tuple, in
 * a form that DuckDB can cast back to the value's type.
 *
 * NULL, booleans, numbers, and nested containers are not quoted. A UNION or
 * VARIANT is written as the value it holds. Everything else is quoted.
 */
export function displayStringForDuckDBValue(value: DuckDBValue): string {
  if (value == null) {
    return 'NULL';
  }
  if (typeof value === 'number') {
    return Object.is(value, -0) ? '-0' : String(value);
  }
  if (value instanceof DuckDBUnionValue || value instanceof DuckDBVariantValue) {
    return displayStringForDuckDBValue(value.value);
  }
  if (
    typeof value === 'boolean' ||
    typeof value === 'bigint' ||
    value instanceof DuckDBDecimalValue ||
    value instanceof DuckDBListValue ||
    value instanceof DuckDBArrayValue ||
    value instanceof DuckDBStructValue ||
    value instanceof DuckDBMapValue ||
    value instanceof DuckDBTupleValue
  ) {
    return value.toString();
  }
  return quotedNestedString(value.toString());
}

/**
 * Quotes text the way DuckDB reads it inside a nested value, with `\` written
 * as `\\` and `'` as `\'`. SQL string literals are different: see
 * `quotedString`.
 */
function quotedNestedString(input: string): string {
  return `'${input.replace(/[\\']/g, '\\$&')}'`;
}
