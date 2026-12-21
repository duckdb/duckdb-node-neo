/* What does V1 report for a DECIMAL wider than 38 digits?
 *
 * Through 2.0, DECIMAL tops out at 38 digits, so its storage is always one of
 * int16 / int32 / int64 / int128, and arithmetic clamps at 38. 2.1 lifts the
 * limit (duckdb/duckdb#26955): a wider DECIMAL stores its unscaled value as a
 * BIGNUM, and arithmetic grows past 38 digits instead of clamping, so an
 * ordinary query such as sum() of a narrow decimal, times 2, now returns one.
 * No V1 signature changes. duckdb_decimal_width still returns a uint8_t, and
 * reports 0 for a width it cannot hold.
 *
 * Builds against either library, like open_result_probe.c:
 *
 *   cd tools/capi-v2 && cc -std=c11 -I libduckdb-v2 decimal_probe.c -L libduckdb-v2 -lduckdb \
 *      -Wl,-rpath,@loader_path/libduckdb-v2 -o decimal_probe && ./decimal_probe
 *
 * Against 2.0.1 (2026-12-21):
 *
 *   sum(x) * 2, x DECIMAL(18,2):  type=19 width=38 scale=2 internal=16 value=2.50
 *   DECIMAL(38,2) * DECIMAL(38,2): type=19 width=38 scale=4 internal=16 value=2.2500
 *   1::DECIMAL(300,0):             error: Binder Error: Type "DECIMAL" does not accept type
 *     parameters ...
 *
 * Against the 2.1.0 alpha at duckdb/duckdb@e8bb5f7 (2026-12-21):
 *
 *   sum(x) * 2, x DECIMAL(18,2):  type=19 width=48 scale=2 internal=35 value=2.50
 *   DECIMAL(38,2) * DECIMAL(38,2): type=19 width=76 scale=4 internal=35 value=2.2500
 *   1::DECIMAL(300,0):             type=19 width=0 scale=0 internal=35 value=1
 *
 * Type 19 is DUCKDB_TYPE_DECIMAL, internal 16 DUCKDB_TYPE_HUGEINT and internal
 * 35 DUCKDB_TYPE_BIGNUM.
 */

#include "duckdb.h"

#include <stdio.h>

static void probe(duckdb_connection con, const char *label, const char *sql) {
	duckdb_result result;
	if (duckdb_query(con, sql, &result) != DuckDBSuccess) {
		const char *message = duckdb_result_error(&result);
		/* The first line is enough to tell the outcome. */
		int length = 0;
		while (message[length] && message[length] != '\n' && length < 60) {
			length++;
		}
		printf("%-31s error: %.*s ...\n", label, length, message);
		duckdb_destroy_result(&result);
		return;
	}
	duckdb_logical_type type = duckdb_column_logical_type(&result, 0);
	char *value = duckdb_value_varchar(&result, 0, 0);
	printf("%-31s type=%d width=%u scale=%u internal=%d value=%s\n", label, (int)duckdb_get_type_id(type),
	       (unsigned)duckdb_decimal_width(type), (unsigned)duckdb_decimal_scale(type),
	       (int)duckdb_decimal_internal_type(type), value);
	duckdb_free(value);
	duckdb_destroy_logical_type(&type);
	duckdb_destroy_result(&result);
}

int main(void) {
	duckdb_database db;
	duckdb_connection con;
	duckdb_open(NULL, &db);
	duckdb_connect(db, &con);
	duckdb_query(con, "create table t as select 1.25::decimal(18,2) as x", NULL);
	probe(con, "sum(x) * 2, x DECIMAL(18,2):", "select sum(x) * 2 from t");
	probe(con, "DECIMAL(38,2) * DECIMAL(38,2):", "select 1.5::decimal(38,2) * 1.5::decimal(38,2)");
	probe(con, "1::DECIMAL(300,0):", "select 1::decimal(300,0)");
	duckdb_disconnect(&con);
	duckdb_close(&db);
	return 0;
}
