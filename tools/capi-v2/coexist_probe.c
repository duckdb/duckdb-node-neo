/* Does opening one database file through both V1 and V2 in a single process get
 * detected?
 *
 * This matters because the plan is to ship both surfaces from one bindings
 * package so consumers can migrate a call site at a time -- which means both
 * APIs running in one process, each opening "its" database.
 *
 *   python3 tools/capi-v2/fetch_libduckdb_v2.py
 *   cc -std=c11 -I libduckdb-v2 coexist_probe.c -L libduckdb-v2 -lduckdb \
 *      -Wl,-rpath,@loader_path/libduckdb-v2 -o coexist_probe && ./coexist_probe
 *
 * Measured against the 2.0 preview (2026-10-10), and unchanged against 2.0.1
 * (2026-11-21) and the 2.1.0 alpha at duckdb/duckdb@e8bb5f7 (2026-12-21):
 *
 *   v1 open:                           ok
 *   v1 open again:                     ok (no conflict reported)
 *   v2 attach same file:               ok (NOT detected) (code 0)
 *   v2 attach again, same instance:    refused (code 3001)
 *   v2 attach again, second instance:  refused (code 3001)
 *   v2 attach again, second env:       ok (NOT detected) (code 0)
 *
 * duckdb_v2_instance_attach rejects a path "already attached on this or any
 * other instance of the environment". A V1 database is under no environment,
 * and neither is an instance of a second environment. V1 in turn only
 * deduplicates through an explicit instance cache. So the cross-API case falls
 * between the two, and so does a second environment.
 *
 * 2.1 adds duckdb_v2_instance_open_shared, which hands every caller for one
 * file a handle to the same instance. Against the 2.1.0 alpha, with the file
 * still open through V1 and attached in the first environment:
 *
 *   v2 open_shared, attached in env:   refused (code 3001)
 *   v2 open_shared, new env:           ok (code 0)
 *   v2 open_shared again, new env:     ok (code 0)
 *     same database through both:      yes (codes 0, 0)
 *   v2 attach, same env as shared:     refused (code 3001)
 *
 * So sharing works within an environment, and is exclusive with attach there,
 * but neither the V1 open nor the first environment's attach is seen.
 */

#include "duckdb.h"
/* Every V2 function is marked unstable in 2.0, and the header declares none of
 * them unless the consumer opts in. */
#define DUCKDB_V2_API_ALLOW_UNSTABLE 1
#include "duckdb_v2.h"
#include "probe_v2_compat.h"

#include <stdio.h>
#include <string.h>

/* Attaches path to instance, prints the outcome, and returns the code. */
static DUCKDB_V2_ERROR attach(const char *label, duckdb_v2_instance_handle instance, const char *path) {
	duckdb_v2_error_info_handle err = NULL;
	DUCKDB_V2_ERROR error = probe_attach(instance, path, true, &err);
	probe_str text = probe_error_text(err);
	printf("%-35s%s (code %d) %.*s\n", label, error == DUCKDB_V2_ERROR_NONE ? "ok (NOT detected)" : "refused",
	       (int)error, (int)text.len, text.ptr ? text.ptr : "");
	if (err) {
		duckdb_v2_error_info_destroy(&err);
	}
	return error;
}

#if DUCKDB_V2_API_VERSION_AT_LEAST(2, 1, 0)
/* Opens path through env's shared instances, prints the outcome, and returns the
 * code. */
static DUCKDB_V2_ERROR open_shared(const char *label, duckdb_v2_environment_handle env, const char *path,
                                   duckdb_v2_instance_handle *out) {
	duckdb_v2_error_info_handle err = NULL;
	DUCKDB_V2_ERROR error =
	    duckdb_v2_instance_open_shared(env, path, strlen(path), NULL, NULL, NULL, NULL, 0, NULL, NULL, out, &err);
	probe_str text = probe_error_text(err);
	printf("%-35s%s (code %d) %.*s\n", label, error == DUCKDB_V2_ERROR_NONE ? "ok" : "refused", (int)error,
	       (int)text.len, text.ptr ? text.ptr : "");
	if (err) {
		duckdb_v2_error_info_destroy(&err);
	}
	return error;
}

/* Runs one statement on a new connection to instance and drains it. */
static DUCKDB_V2_ERROR run_sql(duckdb_v2_instance_handle instance, const char *sql) {
	duckdb_v2_connection_handle conn = NULL;
	duckdb_v2_statement_iterator_handle iterator = NULL;
	duckdb_v2_sql_statement_handle statement = NULL;
	duckdb_v2_result_handle result = NULL;
	idx_t rows_changed = 0;
	DUCKDB_V2_ERROR error = duckdb_v2_connection_create(instance, &conn, NULL);
	if (!error) {
		error = probe_parse_sql(conn, sql, true, &iterator, NULL);
	}
	if (!error) {
		error = duckdb_v2_statement_iterator_next(iterator, &statement, NULL);
	}
	if (!error) {
		error = probe_statement_execute(conn, statement, &result, NULL);
	}
	if (!error) {
		error = duckdb_v2_result_drain(result, &rows_changed, NULL);
	}
	duckdb_v2_result_destroy(&result);
	duckdb_v2_sql_statement_destroy(&statement);
	duckdb_v2_statement_iterator_destroy(&iterator);
	duckdb_v2_connection_destroy(&conn);
	return error;
}
#endif

int main(void) {
	const char *path = "coexist_probe.duckdb";
	remove(path);

	duckdb_database v1_db;
	if (duckdb_open(path, &v1_db) != DuckDBSuccess) {
		printf("v1 open failed\n");
		return 1;
	}
	printf("%-35sok\n", "v1 open:");

	/* V1's own behavior, for reference: plain open does not deduplicate. */
	duckdb_database v1_db_again;
	printf("%-35s%s\n", "v1 open again:",
	       duckdb_open(path, &v1_db_again) == DuckDBSuccess ? "ok (no conflict reported)" : "refused");

	/* The same file through V2, under its own environment. */
	duckdb_v2_environment_handle env = NULL;
	duckdb_v2_instance_handle instance = NULL;
	duckdb_v2_instance_handle second_instance = NULL;
	duckdb_v2_environment_create(&env, NULL);
	duckdb_v2_instance_create(env, &instance, NULL);
	duckdb_v2_instance_create(env, &second_instance, NULL);

	if (attach("v2 attach same file:", instance, path) == DUCKDB_V2_ERROR_NONE) {
		/* Controls: V2 detects the same file within one environment, whichever
		 * instance of it asks. */
		attach("v2 attach again, same instance:", instance, path);
		attach("v2 attach again, second instance:", second_instance, path);

		/* But not across environments. */
		duckdb_v2_environment_handle second_env = NULL;
		duckdb_v2_instance_handle other = NULL;
		duckdb_v2_environment_create(&second_env, NULL);
		duckdb_v2_instance_create(second_env, &other, NULL);
		attach("v2 attach again, second env:", other, path);
		duckdb_v2_instance_destroy(&other);
		duckdb_v2_environment_destroy(&second_env);
	}

#if DUCKDB_V2_API_VERSION_AT_LEAST(2, 1, 0)
	/* 2.1's instance_open_shared hands every caller for one file the same
	 * instance, the way V1's instance cache does. Here the file is still open
	 * through V1 and attached in env. */
	duckdb_v2_instance_handle shared = NULL;
	open_shared("v2 open_shared, attached in env:", env, path, &shared);
	duckdb_v2_instance_destroy(&shared);

	duckdb_v2_environment_handle shared_env = NULL;
	duckdb_v2_instance_handle first = NULL, again = NULL, attacher = NULL;
	duckdb_v2_environment_create(&shared_env, NULL);
	if (open_shared("v2 open_shared, new env:", shared_env, path, &first) == DUCKDB_V2_ERROR_NONE) {
		open_shared("v2 open_shared again, new env:", shared_env, path, &again);
		/* A table created through one handle is visible through the other. */
		DUCKDB_V2_ERROR created = run_sql(first, "create table shared_probe as select 42 as x");
		DUCKDB_V2_ERROR read = again ? run_sql(again, "select x from shared_probe") : DUCKDB_V2_ERROR_INPUT_INVALID;
		printf("%-35s%s (codes %d, %d)\n", "  same database through both:",
		       created == DUCKDB_V2_ERROR_NONE && read == DUCKDB_V2_ERROR_NONE ? "yes" : "no", (int)created,
		       (int)read);
		duckdb_v2_instance_create(shared_env, &attacher, NULL);
		attach("v2 attach, same env as shared:", attacher, path);
	}
	duckdb_v2_instance_destroy(&attacher);
	duckdb_v2_instance_destroy(&again);
	duckdb_v2_instance_destroy(&first);
	duckdb_v2_environment_destroy(&shared_env);
#endif

	duckdb_v2_instance_destroy(&second_instance);
	duckdb_v2_instance_destroy(&instance);
	duckdb_v2_environment_destroy(&env);
	duckdb_close(&v1_db);
	duckdb_close(&v1_db_again);
	remove(path);
	return 0;
}
