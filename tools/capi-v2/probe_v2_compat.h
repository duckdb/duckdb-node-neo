/* The V2 calls the probes make, in one spelling that builds against both the
 * 2.0 and the 2.1 header.
 *
 * 2.0 passes text as a duckdb_v2_str (or duckdb_v2_identifier_t) view, a
 * { ptr, len } struct, by const pointer in and by pointer out. 2.1 drops both
 * types (duckdb/duckdb#28375): text goes in as a pointer and a byte length, and
 * comes out through a const char ** and an idx_t *. parse_sql also takes the
 * SQL's length from 2.1. The wrappers below take and return a probe_str either
 * way, and select the spelling from the header's DUCKDB_V2_API_VERSION.
 *
 * Include it after duckdb_v2.h.
 */

#ifndef PROBE_V2_COMPAT_H
#define PROBE_V2_COMPAT_H

#include <string.h>

#define PROBE_V2_STRING_PAIRS DUCKDB_V2_API_VERSION_AT_LEAST(2, 1, 0)

/* A borrowed, not null-terminated view, as both versions hand text back. */
typedef struct {
	const char *ptr;
	idx_t len;
} probe_str;

static inline idx_t probe_len(const char *s) {
	return s ? (idx_t)strlen(s) : 0;
}

#if !PROBE_V2_STRING_PAIRS
static inline duckdb_v2_str probe_view(const char *s) {
	duckdb_v2_str v;
	v.ptr = s;
	v.len = probe_len(s);
	return v;
}
#endif

/* The error's formatted text; empty when there is no error handle. */
static inline probe_str probe_error_text(duckdb_v2_error_info_handle err) {
	probe_str out = {NULL, 0};
	if (!err) {
		return out;
	}
#if PROBE_V2_STRING_PAIRS
	duckdb_v2_error_info_get_text(err, &out.ptr, &out.len);
#else
	duckdb_v2_str text = {NULL, 0};
	duckdb_v2_error_info_get_text(err, &text);
	out.ptr = text.ptr;
	out.len = text.len;
#endif
	return out;
}

/* ATTACH path to instance under a name derived from the path, as SQL ATTACH
 * without AS does. */
static inline DUCKDB_V2_ERROR probe_attach(duckdb_v2_instance_handle instance, const char *path, bool make_default,
                                    duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_instance_attach(instance, NULL, 0, path, probe_len(path), NULL, make_default, err);
#else
	duckdb_v2_str view = probe_view(path);
	return duckdb_v2_instance_attach(instance, NULL, &view, NULL, make_default, err);
#endif
}

static inline DUCKDB_V2_ERROR probe_parse_sql(duckdb_v2_connection_handle conn, const char *sql,
                                       bool apply_invalidation_policy, duckdb_v2_statement_iterator_handle *out,
                                       duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_parse_sql(conn, sql, probe_len(sql), apply_invalidation_policy, out, err);
#else
	return duckdb_v2_parse_sql(conn, sql, apply_invalidation_policy, out, err);
#endif
}

/* Executes a statement that takes no parameters. 2.1 adds the parameter names'
 * lengths after the names. */
static inline DUCKDB_V2_ERROR probe_statement_execute(duckdb_v2_connection_handle conn,
                                               duckdb_v2_sql_statement_handle statement,
                                               duckdb_v2_result_handle *out_result, duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_statement_execute(conn, statement, NULL, NULL, NULL, 0, out_result, err);
#else
	return duckdb_v2_statement_execute(conn, statement, NULL, NULL, 0, out_result, err);
#endif
}

/* The field's name and its borrowed type. */
static inline DUCKDB_V2_ERROR probe_schema_get_field(duckdb_v2_schema_handle schema, idx_t index, probe_str *out_name,
                                              duckdb_v2_logical_type_handle *out_type,
                                              duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_schema_get_field(schema, index, &out_name->ptr, &out_name->len, out_type, err);
#else
	duckdb_v2_identifier_t name = {NULL, 0};
	DUCKDB_V2_ERROR error = duckdb_v2_schema_get_field(schema, index, &name, out_type, err);
	out_name->ptr = name.ptr;
	out_name->len = name.len;
	return error;
#endif
}

static inline DUCKDB_V2_ERROR probe_option_get_name(duckdb_v2_option_handle option, probe_str *out,
                                             duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_option_get_name(option, &out->ptr, &out->len, err);
#else
	duckdb_v2_identifier_t name = {NULL, 0};
	DUCKDB_V2_ERROR error = duckdb_v2_option_get_name(option, &name, err);
	out->ptr = name.ptr;
	out->len = name.len;
	return error;
#endif
}

static inline DUCKDB_V2_ERROR probe_option_get_description(duckdb_v2_option_handle option, probe_str *out,
                                                    duckdb_v2_error_info_handle *err) {
#if PROBE_V2_STRING_PAIRS
	return duckdb_v2_option_get_description(option, &out->ptr, &out->len, err);
#else
	duckdb_v2_str text = {NULL, 0};
	DUCKDB_V2_ERROR error = duckdb_v2_option_get_description(option, &text, err);
	out->ptr = text.ptr;
	out->len = text.len;
	return error;
#endif
}

#endif
