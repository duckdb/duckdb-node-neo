#include "napi_setup.h"

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "duckdb.h"

#include "bindings_config.h"
#include "conversion_helpers.h"
#include "externals.h"
#include "log_storage_helpers.h"
#include "napi_ref_reaper.h"
#include "scalar_function_helpers.h"
#include "copy_function_helpers.h"
#include "table_function_helpers.h"
#include "promise_workers.h"
#include "enums.h"

// Addon

class DuckDBNodeAddon : public Napi::Addon<DuckDBNodeAddon> {

public:

  DuckDBNodeAddon(Napi::Env env, Napi::Object exports) : ref_reaper(NapiRefReaper::New(env)) {
    DefineAddon(exports, {
      InstanceValue("sizeof_bool", Napi::Number::New(env, sizeof(bool))),

      InstanceValue("CatalogEntryType", CreateCatalogEntryTypeEnum(env)),
      InstanceValue("ConfigOptionScope", CreateConfigOptionScopeEnum(env)),
      InstanceValue("FileFlag", CreateFileFlagEnum(env)),
      InstanceValue("PendingState", CreatePendingStateEnum(env)),
      InstanceValue("ResultType", CreateResultTypeEnum(env)),
      InstanceValue("StatementType", CreateStatementTypeEnum(env)),
      InstanceValue("Type", CreateTypeEnum(env)),

      InstanceMethod("from_date", &DuckDBNodeAddon::from_date),
      InstanceMethod("to_date", &DuckDBNodeAddon::to_date),
      InstanceMethod("is_finite_date", &DuckDBNodeAddon::is_finite_date),
      InstanceMethod("from_time", &DuckDBNodeAddon::from_time),
      InstanceMethod("create_time_tz", &DuckDBNodeAddon::create_time_tz),
      InstanceMethod("from_time_tz", &DuckDBNodeAddon::from_time_tz),
      InstanceMethod("to_time", &DuckDBNodeAddon::to_time),
      InstanceMethod("from_timestamp", &DuckDBNodeAddon::from_timestamp),
      InstanceMethod("to_timestamp", &DuckDBNodeAddon::to_timestamp),
      InstanceMethod("is_finite_timestamp", &DuckDBNodeAddon::is_finite_timestamp),
      InstanceMethod("is_finite_timestamp_s", &DuckDBNodeAddon::is_finite_timestamp_s),
      InstanceMethod("is_finite_timestamp_ms", &DuckDBNodeAddon::is_finite_timestamp_ms),
      InstanceMethod("is_finite_timestamp_ns", &DuckDBNodeAddon::is_finite_timestamp_ns),
      InstanceMethod("hugeint_to_double", &DuckDBNodeAddon::hugeint_to_double),
      InstanceMethod("double_to_hugeint", &DuckDBNodeAddon::double_to_hugeint),
      InstanceMethod("uhugeint_to_double", &DuckDBNodeAddon::uhugeint_to_double),
      InstanceMethod("double_to_uhugeint", &DuckDBNodeAddon::double_to_uhugeint),
      InstanceMethod("double_to_decimal", &DuckDBNodeAddon::double_to_decimal),
      InstanceMethod("decimal_to_double", &DuckDBNodeAddon::decimal_to_double),

      InstanceMethod("appender_create", &DuckDBNodeAddon::appender_create),
      InstanceMethod("appender_create_ext", &DuckDBNodeAddon::appender_create_ext),
      InstanceMethod("appender_column_count", &DuckDBNodeAddon::appender_column_count),
      InstanceMethod("appender_column_type", &DuckDBNodeAddon::appender_column_type),
      InstanceMethod("appender_flush_sync", &DuckDBNodeAddon::appender_flush_sync),
      InstanceMethod("appender_clear", &DuckDBNodeAddon::appender_clear),
      InstanceMethod("appender_close_sync", &DuckDBNodeAddon::appender_close_sync),
      InstanceMethod("appender_end_row", &DuckDBNodeAddon::appender_end_row),
      InstanceMethod("append_default", &DuckDBNodeAddon::append_default),
      InstanceMethod("append_bool", &DuckDBNodeAddon::append_bool),
      InstanceMethod("append_int8", &DuckDBNodeAddon::append_int8),
      InstanceMethod("append_int16", &DuckDBNodeAddon::append_int16),
      InstanceMethod("append_int32", &DuckDBNodeAddon::append_int32),
      InstanceMethod("append_int64", &DuckDBNodeAddon::append_int64),
      InstanceMethod("append_hugeint", &DuckDBNodeAddon::append_hugeint),
      InstanceMethod("append_uint8", &DuckDBNodeAddon::append_uint8),
      InstanceMethod("append_uint16", &DuckDBNodeAddon::append_uint16),
      InstanceMethod("append_uint32", &DuckDBNodeAddon::append_uint32),
      InstanceMethod("append_uint64", &DuckDBNodeAddon::append_uint64),
      InstanceMethod("append_uhugeint", &DuckDBNodeAddon::append_uhugeint),
      InstanceMethod("append_float", &DuckDBNodeAddon::append_float),
      InstanceMethod("append_double", &DuckDBNodeAddon::append_double),
      InstanceMethod("append_date", &DuckDBNodeAddon::append_date),
      InstanceMethod("append_time", &DuckDBNodeAddon::append_time),
      InstanceMethod("append_timestamp", &DuckDBNodeAddon::append_timestamp),
      InstanceMethod("append_interval", &DuckDBNodeAddon::append_interval),
      InstanceMethod("append_varchar", &DuckDBNodeAddon::append_varchar),
      InstanceMethod("append_blob", &DuckDBNodeAddon::append_blob),
      InstanceMethod("append_null", &DuckDBNodeAddon::append_null),
      InstanceMethod("append_value", &DuckDBNodeAddon::append_value),
      InstanceMethod("append_data_chunk", &DuckDBNodeAddon::append_data_chunk),

      InstanceMethod("client_context_get_catalog", &DuckDBNodeAddon::client_context_get_catalog),
      InstanceMethod("catalog_get_type_name", &DuckDBNodeAddon::catalog_get_type_name),
      InstanceMethod("catalog_get_entry", &DuckDBNodeAddon::catalog_get_entry),
      InstanceMethod("catalog_entry_get_type", &DuckDBNodeAddon::catalog_entry_get_type),
      InstanceMethod("catalog_entry_get_name", &DuckDBNodeAddon::catalog_entry_get_name),

      InstanceMethod("create_config_option", &DuckDBNodeAddon::create_config_option),
      InstanceMethod("config_option_set_name", &DuckDBNodeAddon::config_option_set_name),
      InstanceMethod("config_option_set_type", &DuckDBNodeAddon::config_option_set_type),
      InstanceMethod("config_option_set_default_value", &DuckDBNodeAddon::config_option_set_default_value),
      InstanceMethod("config_option_set_default_scope", &DuckDBNodeAddon::config_option_set_default_scope),
      InstanceMethod("config_option_set_description", &DuckDBNodeAddon::config_option_set_description),
      InstanceMethod("register_config_option", &DuckDBNodeAddon::register_config_option),
      InstanceMethod("client_context_get_config_option", &DuckDBNodeAddon::client_context_get_config_option),

      InstanceMethod("connect", &DuckDBNodeAddon::connect),
      InstanceMethod("interrupt", &DuckDBNodeAddon::interrupt),
      InstanceMethod("query_progress", &DuckDBNodeAddon::query_progress),
      InstanceMethod("disconnect_sync", &DuckDBNodeAddon::disconnect_sync),
      InstanceMethod("connection_get_client_context", &DuckDBNodeAddon::connection_get_client_context),
      InstanceMethod("client_context_get_connection_id", &DuckDBNodeAddon::client_context_get_connection_id),
      InstanceMethod("get_table_names", &DuckDBNodeAddon::get_table_names),

      InstanceMethod("create_copy_function", &DuckDBNodeAddon::create_copy_function),
      InstanceMethod("copy_function_set_name", &DuckDBNodeAddon::copy_function_set_name),
      InstanceMethod("copy_function_set_extra_info", &DuckDBNodeAddon::copy_function_set_extra_info),
      InstanceMethod("register_copy_function", &DuckDBNodeAddon::register_copy_function),
      InstanceMethod("destroy_copy_function_sync", &DuckDBNodeAddon::destroy_copy_function_sync),
      InstanceMethod("copy_function_set_bind", &DuckDBNodeAddon::copy_function_set_bind),
      InstanceMethod("copy_function_bind_set_error", &DuckDBNodeAddon::copy_function_bind_set_error),
      InstanceMethod("copy_function_bind_get_extra_info", &DuckDBNodeAddon::copy_function_bind_get_extra_info),
      InstanceMethod("copy_function_bind_get_client_context", &DuckDBNodeAddon::copy_function_bind_get_client_context),
      InstanceMethod("copy_function_bind_get_column_count", &DuckDBNodeAddon::copy_function_bind_get_column_count),
      InstanceMethod("copy_function_bind_get_column_type", &DuckDBNodeAddon::copy_function_bind_get_column_type),
      InstanceMethod("copy_function_bind_get_options", &DuckDBNodeAddon::copy_function_bind_get_options),
      InstanceMethod("copy_function_bind_set_bind_data", &DuckDBNodeAddon::copy_function_bind_set_bind_data),
      InstanceMethod("copy_function_set_global_init", &DuckDBNodeAddon::copy_function_set_global_init),
      InstanceMethod("copy_function_global_init_set_error", &DuckDBNodeAddon::copy_function_global_init_set_error),
      InstanceMethod("copy_function_global_init_get_extra_info", &DuckDBNodeAddon::copy_function_global_init_get_extra_info),
      InstanceMethod("copy_function_global_init_get_client_context", &DuckDBNodeAddon::copy_function_global_init_get_client_context),
      InstanceMethod("copy_function_global_init_get_bind_data", &DuckDBNodeAddon::copy_function_global_init_get_bind_data),
      InstanceMethod("copy_function_global_init_get_file_path", &DuckDBNodeAddon::copy_function_global_init_get_file_path),
      InstanceMethod("copy_function_global_init_set_global_state", &DuckDBNodeAddon::copy_function_global_init_set_global_state),
      InstanceMethod("copy_function_set_sink", &DuckDBNodeAddon::copy_function_set_sink),
      InstanceMethod("copy_function_sink_set_error", &DuckDBNodeAddon::copy_function_sink_set_error),
      InstanceMethod("copy_function_sink_get_extra_info", &DuckDBNodeAddon::copy_function_sink_get_extra_info),
      InstanceMethod("copy_function_sink_get_client_context", &DuckDBNodeAddon::copy_function_sink_get_client_context),
      InstanceMethod("copy_function_sink_get_bind_data", &DuckDBNodeAddon::copy_function_sink_get_bind_data),
      InstanceMethod("copy_function_sink_get_global_state", &DuckDBNodeAddon::copy_function_sink_get_global_state),
      InstanceMethod("copy_function_set_finalize", &DuckDBNodeAddon::copy_function_set_finalize),
      InstanceMethod("copy_function_finalize_set_error", &DuckDBNodeAddon::copy_function_finalize_set_error),
      InstanceMethod("copy_function_finalize_get_extra_info", &DuckDBNodeAddon::copy_function_finalize_get_extra_info),
      InstanceMethod("copy_function_finalize_get_client_context", &DuckDBNodeAddon::copy_function_finalize_get_client_context),
      InstanceMethod("copy_function_finalize_get_bind_data", &DuckDBNodeAddon::copy_function_finalize_get_bind_data),
      InstanceMethod("copy_function_finalize_get_global_state", &DuckDBNodeAddon::copy_function_finalize_get_global_state),
      InstanceMethod("copy_function_set_copy_from_function", &DuckDBNodeAddon::copy_function_set_copy_from_function),

      InstanceMethod("create_data_chunk", &DuckDBNodeAddon::create_data_chunk),
      InstanceMethod("data_chunk_reset", &DuckDBNodeAddon::data_chunk_reset),
      InstanceMethod("data_chunk_get_column_count", &DuckDBNodeAddon::data_chunk_get_column_count),
      InstanceMethod("data_chunk_get_vector", &DuckDBNodeAddon::data_chunk_get_vector),
      InstanceMethod("data_chunk_get_size", &DuckDBNodeAddon::data_chunk_get_size),
      InstanceMethod("data_chunk_set_size", &DuckDBNodeAddon::data_chunk_set_size),

      InstanceMethod("create_instance_cache", &DuckDBNodeAddon::create_instance_cache),
      InstanceMethod("get_or_create_from_cache", &DuckDBNodeAddon::get_or_create_from_cache),
      InstanceMethod("open", &DuckDBNodeAddon::open),
      InstanceMethod("close_sync", &DuckDBNodeAddon::close_sync),
      InstanceMethod("library_version", &DuckDBNodeAddon::library_version),
      InstanceMethod("create_config", &DuckDBNodeAddon::create_config),
      InstanceMethod("config_count", &DuckDBNodeAddon::config_count),
      InstanceMethod("get_config_flag", &DuckDBNodeAddon::get_config_flag),
      InstanceMethod("set_config", &DuckDBNodeAddon::set_config),

      InstanceMethod("client_context_get_file_system", &DuckDBNodeAddon::client_context_get_file_system),
      InstanceMethod("file_system_open_sync", &DuckDBNodeAddon::file_system_open_sync),
      InstanceMethod("create_file_open_options", &DuckDBNodeAddon::create_file_open_options),
      InstanceMethod("file_open_options_set_flag", &DuckDBNodeAddon::file_open_options_set_flag),
      InstanceMethod("file_handle_read_sync", &DuckDBNodeAddon::file_handle_read_sync),
      InstanceMethod("file_handle_write_sync", &DuckDBNodeAddon::file_handle_write_sync),
      InstanceMethod("file_handle_tell", &DuckDBNodeAddon::file_handle_tell),
      InstanceMethod("file_handle_size", &DuckDBNodeAddon::file_handle_size),
      InstanceMethod("file_handle_seek", &DuckDBNodeAddon::file_handle_seek),
      InstanceMethod("file_handle_sync_sync", &DuckDBNodeAddon::file_handle_sync_sync),
      InstanceMethod("file_handle_close_sync", &DuckDBNodeAddon::file_handle_close_sync),

      InstanceMethod("create_log_storage", &DuckDBNodeAddon::create_log_storage),
      InstanceMethod("destroy_log_storage_sync", &DuckDBNodeAddon::destroy_log_storage_sync),
      InstanceMethod("log_storage_set_write_log_entry", &DuckDBNodeAddon::log_storage_set_write_log_entry),
      InstanceMethod("log_storage_set_extra_data", &DuckDBNodeAddon::log_storage_set_extra_data),
      InstanceMethod("log_storage_set_name", &DuckDBNodeAddon::log_storage_set_name),
      InstanceMethod("register_log_storage", &DuckDBNodeAddon::register_log_storage),

      InstanceMethod("create_logical_type", &DuckDBNodeAddon::create_logical_type),
      InstanceMethod("logical_type_get_alias", &DuckDBNodeAddon::logical_type_get_alias),
      InstanceMethod("logical_type_set_alias", &DuckDBNodeAddon::logical_type_set_alias),
      InstanceMethod("create_list_type", &DuckDBNodeAddon::create_list_type),
      InstanceMethod("create_array_type", &DuckDBNodeAddon::create_array_type),
      InstanceMethod("create_map_type", &DuckDBNodeAddon::create_map_type),
      InstanceMethod("create_union_type", &DuckDBNodeAddon::create_union_type),
      InstanceMethod("create_struct_type", &DuckDBNodeAddon::create_struct_type),
      InstanceMethod("create_enum_type", &DuckDBNodeAddon::create_enum_type),
      InstanceMethod("create_decimal_type", &DuckDBNodeAddon::create_decimal_type),
      InstanceMethod("get_type_id", &DuckDBNodeAddon::get_type_id),
      InstanceMethod("decimal_width", &DuckDBNodeAddon::decimal_width),
      InstanceMethod("decimal_scale", &DuckDBNodeAddon::decimal_scale),
      InstanceMethod("decimal_internal_type", &DuckDBNodeAddon::decimal_internal_type),
      InstanceMethod("enum_internal_type", &DuckDBNodeAddon::enum_internal_type),
      InstanceMethod("enum_dictionary_size", &DuckDBNodeAddon::enum_dictionary_size),
      InstanceMethod("enum_dictionary_value", &DuckDBNodeAddon::enum_dictionary_value),
      InstanceMethod("list_type_child_type", &DuckDBNodeAddon::list_type_child_type),
      InstanceMethod("array_type_child_type", &DuckDBNodeAddon::array_type_child_type),
      InstanceMethod("array_type_array_size", &DuckDBNodeAddon::array_type_array_size),
      InstanceMethod("map_type_key_type", &DuckDBNodeAddon::map_type_key_type),
      InstanceMethod("map_type_value_type", &DuckDBNodeAddon::map_type_value_type),
      InstanceMethod("struct_type_child_count", &DuckDBNodeAddon::struct_type_child_count),
      InstanceMethod("struct_type_child_name", &DuckDBNodeAddon::struct_type_child_name),
      InstanceMethod("struct_type_child_type", &DuckDBNodeAddon::struct_type_child_type),
      InstanceMethod("union_type_member_count", &DuckDBNodeAddon::union_type_member_count),
      InstanceMethod("union_type_member_name", &DuckDBNodeAddon::union_type_member_name),
      InstanceMethod("union_type_member_type", &DuckDBNodeAddon::union_type_member_type),
      InstanceMethod("geometry_type_get_crs", &DuckDBNodeAddon::geometry_type_get_crs),

      InstanceMethod("pending_prepared", &DuckDBNodeAddon::pending_prepared),
      InstanceMethod("destroy_pending_sync", &DuckDBNodeAddon::destroy_pending_sync),
      InstanceMethod("pending_error", &DuckDBNodeAddon::pending_error),
      InstanceMethod("pending_execute_task", &DuckDBNodeAddon::pending_execute_task),
      InstanceMethod("pending_execute_check_state", &DuckDBNodeAddon::pending_execute_check_state),
      InstanceMethod("execute_pending", &DuckDBNodeAddon::execute_pending),
      InstanceMethod("pending_execution_is_finished", &DuckDBNodeAddon::pending_execution_is_finished),

      InstanceMethod("prepare", &DuckDBNodeAddon::prepare),
      InstanceMethod("destroy_prepare_sync", &DuckDBNodeAddon::destroy_prepare_sync),
      InstanceMethod("nparams", &DuckDBNodeAddon::nparams),
      InstanceMethod("parameter_name", &DuckDBNodeAddon::parameter_name),
      InstanceMethod("param_type", &DuckDBNodeAddon::param_type),
      InstanceMethod("param_logical_type", &DuckDBNodeAddon::param_logical_type),
      InstanceMethod("clear_bindings", &DuckDBNodeAddon::clear_bindings),
      InstanceMethod("prepared_statement_type", &DuckDBNodeAddon::prepared_statement_type),
      InstanceMethod("prepared_statement_column_count", &DuckDBNodeAddon::prepared_statement_column_count),
      InstanceMethod("prepared_statement_column_name", &DuckDBNodeAddon::prepared_statement_column_name),
      InstanceMethod("prepared_statement_column_logical_type", &DuckDBNodeAddon::prepared_statement_column_logical_type),
      InstanceMethod("prepared_statement_column_type", &DuckDBNodeAddon::prepared_statement_column_type),
      InstanceMethod("bind_value", &DuckDBNodeAddon::bind_value),
      InstanceMethod("bind_parameter_index", &DuckDBNodeAddon::bind_parameter_index),
      InstanceMethod("bind_boolean", &DuckDBNodeAddon::bind_boolean),
      InstanceMethod("bind_int8", &DuckDBNodeAddon::bind_int8),
      InstanceMethod("bind_int16", &DuckDBNodeAddon::bind_int16),
      InstanceMethod("bind_int32", &DuckDBNodeAddon::bind_int32),
      InstanceMethod("bind_int64", &DuckDBNodeAddon::bind_int64),
      InstanceMethod("bind_hugeint", &DuckDBNodeAddon::bind_hugeint),
      InstanceMethod("bind_uhugeint", &DuckDBNodeAddon::bind_uhugeint),
      InstanceMethod("bind_decimal", &DuckDBNodeAddon::bind_decimal),
      InstanceMethod("bind_uint8", &DuckDBNodeAddon::bind_uint8),
      InstanceMethod("bind_uint16", &DuckDBNodeAddon::bind_uint16),
      InstanceMethod("bind_uint32", &DuckDBNodeAddon::bind_uint32),
      InstanceMethod("bind_uint64", &DuckDBNodeAddon::bind_uint64),
      InstanceMethod("bind_float", &DuckDBNodeAddon::bind_float),
      InstanceMethod("bind_double", &DuckDBNodeAddon::bind_double),
      InstanceMethod("bind_date", &DuckDBNodeAddon::bind_date),
      InstanceMethod("bind_time", &DuckDBNodeAddon::bind_time),
      InstanceMethod("bind_timestamp", &DuckDBNodeAddon::bind_timestamp),
      InstanceMethod("bind_timestamp_tz", &DuckDBNodeAddon::bind_timestamp_tz),
      InstanceMethod("bind_interval", &DuckDBNodeAddon::bind_interval),
      InstanceMethod("bind_varchar", &DuckDBNodeAddon::bind_varchar),
      InstanceMethod("bind_blob", &DuckDBNodeAddon::bind_blob),
      InstanceMethod("bind_null", &DuckDBNodeAddon::bind_null),
      InstanceMethod("execute_prepared", &DuckDBNodeAddon::execute_prepared),
      InstanceMethod("extract_statements", &DuckDBNodeAddon::extract_statements),
      InstanceMethod("prepare_extracted_statement", &DuckDBNodeAddon::prepare_extracted_statement),
      InstanceMethod("extract_statements_error", &DuckDBNodeAddon::extract_statements_error),
      InstanceMethod("execute_prepared_streaming", &DuckDBNodeAddon::execute_prepared_streaming),
      InstanceMethod("pending_prepared_streaming", &DuckDBNodeAddon::pending_prepared_streaming),

      InstanceMethod("query", &DuckDBNodeAddon::query),
      InstanceMethod("destroy_result_sync", &DuckDBNodeAddon::destroy_result_sync),
      InstanceMethod("column_name", &DuckDBNodeAddon::column_name),
      InstanceMethod("column_type", &DuckDBNodeAddon::column_type),
      InstanceMethod("result_statement_type", &DuckDBNodeAddon::result_statement_type),
      InstanceMethod("column_logical_type", &DuckDBNodeAddon::column_logical_type),
      InstanceMethod("column_count", &DuckDBNodeAddon::column_count),
      InstanceMethod("rows_changed", &DuckDBNodeAddon::rows_changed),
      InstanceMethod("result_return_type", &DuckDBNodeAddon::result_return_type),
      InstanceMethod("fetch_chunk", &DuckDBNodeAddon::fetch_chunk),
      InstanceMethod("vector_size", &DuckDBNodeAddon::vector_size),
      InstanceMethod("row_count", &DuckDBNodeAddon::row_count),
      InstanceMethod("result_get_chunk", &DuckDBNodeAddon::result_get_chunk),
      InstanceMethod("result_is_streaming", &DuckDBNodeAddon::result_is_streaming),
      InstanceMethod("result_chunk_count", &DuckDBNodeAddon::result_chunk_count),

      InstanceMethod("create_scalar_function", &DuckDBNodeAddon::create_scalar_function),
      InstanceMethod("destroy_scalar_function_sync", &DuckDBNodeAddon::destroy_scalar_function_sync),
      InstanceMethod("scalar_function_set_name", &DuckDBNodeAddon::scalar_function_set_name),
      InstanceMethod("scalar_function_set_varargs", &DuckDBNodeAddon::scalar_function_set_varargs),
      InstanceMethod("scalar_function_set_special_handling", &DuckDBNodeAddon::scalar_function_set_special_handling),
      InstanceMethod("scalar_function_set_volatile", &DuckDBNodeAddon::scalar_function_set_volatile),
      InstanceMethod("scalar_function_add_parameter", &DuckDBNodeAddon::scalar_function_add_parameter),
      InstanceMethod("scalar_function_set_return_type", &DuckDBNodeAddon::scalar_function_set_return_type),
      InstanceMethod("scalar_function_set_extra_info", &DuckDBNodeAddon::scalar_function_set_extra_info),
      InstanceMethod("scalar_function_set_bind", &DuckDBNodeAddon::scalar_function_set_bind),
      InstanceMethod("scalar_function_set_bind_data", &DuckDBNodeAddon::scalar_function_set_bind_data),
      InstanceMethod("scalar_function_bind_set_error", &DuckDBNodeAddon::scalar_function_bind_set_error),
      InstanceMethod("scalar_function_set_function", &DuckDBNodeAddon::scalar_function_set_function),
      InstanceMethod("register_scalar_function", &DuckDBNodeAddon::register_scalar_function),
      InstanceMethod("scalar_function_get_extra_info", &DuckDBNodeAddon::scalar_function_get_extra_info),
      InstanceMethod("scalar_function_bind_get_extra_info", &DuckDBNodeAddon::scalar_function_bind_get_extra_info),
      InstanceMethod("scalar_function_get_bind_data", &DuckDBNodeAddon::scalar_function_get_bind_data),
      InstanceMethod("scalar_function_get_client_context", &DuckDBNodeAddon::scalar_function_get_client_context),
      InstanceMethod("scalar_function_set_error", &DuckDBNodeAddon::scalar_function_set_error),
      InstanceMethod("scalar_function_get_state", &DuckDBNodeAddon::scalar_function_get_state),
      InstanceMethod("scalar_function_set_init", &DuckDBNodeAddon::scalar_function_set_init),
      InstanceMethod("scalar_function_init_set_error", &DuckDBNodeAddon::scalar_function_init_set_error),
      InstanceMethod("scalar_function_init_set_state", &DuckDBNodeAddon::scalar_function_init_set_state),
      InstanceMethod("scalar_function_init_get_client_context", &DuckDBNodeAddon::scalar_function_init_get_client_context),
      InstanceMethod("scalar_function_init_get_bind_data", &DuckDBNodeAddon::scalar_function_init_get_bind_data),
      InstanceMethod("scalar_function_init_get_extra_info", &DuckDBNodeAddon::scalar_function_init_get_extra_info),

      InstanceMethod("create_table_function", &DuckDBNodeAddon::create_table_function),
      InstanceMethod("destroy_table_function_sync", &DuckDBNodeAddon::destroy_table_function_sync),
      InstanceMethod("table_function_set_name", &DuckDBNodeAddon::table_function_set_name),
      InstanceMethod("table_function_add_parameter", &DuckDBNodeAddon::table_function_add_parameter),
      InstanceMethod("table_function_add_named_parameter", &DuckDBNodeAddon::table_function_add_named_parameter),
      InstanceMethod("table_function_set_extra_info", &DuckDBNodeAddon::table_function_set_extra_info),
      InstanceMethod("table_function_set_bind", &DuckDBNodeAddon::table_function_set_bind),
      InstanceMethod("table_function_set_init", &DuckDBNodeAddon::table_function_set_init),
      InstanceMethod("table_function_set_local_init", &DuckDBNodeAddon::table_function_set_local_init),
      InstanceMethod("table_function_set_function", &DuckDBNodeAddon::table_function_set_function),
      InstanceMethod("table_function_supports_projection_pushdown", &DuckDBNodeAddon::table_function_supports_projection_pushdown),
      InstanceMethod("register_table_function", &DuckDBNodeAddon::register_table_function),
      InstanceMethod("bind_get_extra_info", &DuckDBNodeAddon::bind_get_extra_info),
      InstanceMethod("table_function_get_client_context", &DuckDBNodeAddon::table_function_get_client_context),
      InstanceMethod("bind_add_result_column", &DuckDBNodeAddon::bind_add_result_column),
      InstanceMethod("bind_get_parameter_count", &DuckDBNodeAddon::bind_get_parameter_count),
      InstanceMethod("bind_get_parameter", &DuckDBNodeAddon::bind_get_parameter),
      InstanceMethod("bind_get_named_parameter", &DuckDBNodeAddon::bind_get_named_parameter),
      InstanceMethod("bind_set_bind_data", &DuckDBNodeAddon::bind_set_bind_data),
      InstanceMethod("bind_set_cardinality", &DuckDBNodeAddon::bind_set_cardinality),
      InstanceMethod("bind_set_error", &DuckDBNodeAddon::bind_set_error),
      InstanceMethod("init_get_extra_info", &DuckDBNodeAddon::init_get_extra_info),
      InstanceMethod("init_get_bind_data", &DuckDBNodeAddon::init_get_bind_data),
      InstanceMethod("init_set_init_data", &DuckDBNodeAddon::init_set_init_data),
      InstanceMethod("init_get_column_count", &DuckDBNodeAddon::init_get_column_count),
      InstanceMethod("init_get_column_index", &DuckDBNodeAddon::init_get_column_index),
      InstanceMethod("init_set_max_threads", &DuckDBNodeAddon::init_set_max_threads),
      InstanceMethod("init_set_error", &DuckDBNodeAddon::init_set_error),
      InstanceMethod("function_get_extra_info", &DuckDBNodeAddon::function_get_extra_info),
      InstanceMethod("function_get_bind_data", &DuckDBNodeAddon::function_get_bind_data),
      InstanceMethod("function_get_init_data", &DuckDBNodeAddon::function_get_init_data),
      InstanceMethod("function_get_local_init_data", &DuckDBNodeAddon::function_get_local_init_data),
      InstanceMethod("function_set_error", &DuckDBNodeAddon::function_set_error),
      InstanceMethod("table_function_bind_get_result_column_count", &DuckDBNodeAddon::table_function_bind_get_result_column_count),
      InstanceMethod("table_function_bind_get_result_column_name", &DuckDBNodeAddon::table_function_bind_get_result_column_name),
      InstanceMethod("table_function_bind_get_result_column_type", &DuckDBNodeAddon::table_function_bind_get_result_column_type),

      InstanceMethod("create_varchar", &DuckDBNodeAddon::create_varchar),
      InstanceMethod("create_bool", &DuckDBNodeAddon::create_bool),
      InstanceMethod("create_int8", &DuckDBNodeAddon::create_int8),
      InstanceMethod("create_uint8", &DuckDBNodeAddon::create_uint8),
      InstanceMethod("create_int16", &DuckDBNodeAddon::create_int16),
      InstanceMethod("create_uint16", &DuckDBNodeAddon::create_uint16),
      InstanceMethod("create_int32", &DuckDBNodeAddon::create_int32),
      InstanceMethod("create_uint32", &DuckDBNodeAddon::create_uint32),
      InstanceMethod("create_uint64", &DuckDBNodeAddon::create_uint64),
      InstanceMethod("create_int64", &DuckDBNodeAddon::create_int64),
      InstanceMethod("create_hugeint", &DuckDBNodeAddon::create_hugeint),
      InstanceMethod("create_uhugeint", &DuckDBNodeAddon::create_uhugeint),
      InstanceMethod("create_bignum", &DuckDBNodeAddon::create_bignum),
      InstanceMethod("create_decimal", &DuckDBNodeAddon::create_decimal),
      InstanceMethod("create_float", &DuckDBNodeAddon::create_float),
      InstanceMethod("create_double", &DuckDBNodeAddon::create_double),
      InstanceMethod("create_date", &DuckDBNodeAddon::create_date),
      InstanceMethod("create_time", &DuckDBNodeAddon::create_time),
      InstanceMethod("create_time_ns", &DuckDBNodeAddon::create_time_ns),
      InstanceMethod("create_time_tz_value", &DuckDBNodeAddon::create_time_tz_value),
      InstanceMethod("create_timestamp", &DuckDBNodeAddon::create_timestamp),
      InstanceMethod("create_timestamp_tz", &DuckDBNodeAddon::create_timestamp_tz),
      InstanceMethod("create_timestamp_tz_ns", &DuckDBNodeAddon::create_timestamp_tz_ns),
      InstanceMethod("create_timestamp_s", &DuckDBNodeAddon::create_timestamp_s),
      InstanceMethod("create_timestamp_ms", &DuckDBNodeAddon::create_timestamp_ms),
      InstanceMethod("create_timestamp_ns", &DuckDBNodeAddon::create_timestamp_ns),
      InstanceMethod("create_interval", &DuckDBNodeAddon::create_interval),
      InstanceMethod("create_blob", &DuckDBNodeAddon::create_blob),
      InstanceMethod("create_bit", &DuckDBNodeAddon::create_bit),
      InstanceMethod("create_uuid", &DuckDBNodeAddon::create_uuid),
      InstanceMethod("get_bool", &DuckDBNodeAddon::get_bool),
      InstanceMethod("get_int8", &DuckDBNodeAddon::get_int8),
      InstanceMethod("get_uint8", &DuckDBNodeAddon::get_uint8),
      InstanceMethod("get_int16", &DuckDBNodeAddon::get_int16),
      InstanceMethod("get_uint16", &DuckDBNodeAddon::get_uint16),
      InstanceMethod("get_int32", &DuckDBNodeAddon::get_int32),
      InstanceMethod("get_uint32", &DuckDBNodeAddon::get_uint32),
      InstanceMethod("get_int64", &DuckDBNodeAddon::get_int64),
      InstanceMethod("get_uint64", &DuckDBNodeAddon::get_uint64),
      InstanceMethod("get_hugeint", &DuckDBNodeAddon::get_hugeint),
      InstanceMethod("get_uhugeint", &DuckDBNodeAddon::get_uhugeint),
      InstanceMethod("get_bignum", &DuckDBNodeAddon::get_bignum),
      InstanceMethod("get_decimal", &DuckDBNodeAddon::get_decimal),
      InstanceMethod("get_float", &DuckDBNodeAddon::get_float),
      InstanceMethod("get_double", &DuckDBNodeAddon::get_double),
      InstanceMethod("get_date", &DuckDBNodeAddon::get_date),
      InstanceMethod("get_time", &DuckDBNodeAddon::get_time),
      InstanceMethod("get_time_ns", &DuckDBNodeAddon::get_time_ns),
      InstanceMethod("get_time_tz", &DuckDBNodeAddon::get_time_tz),
      InstanceMethod("get_timestamp", &DuckDBNodeAddon::get_timestamp),
      InstanceMethod("get_timestamp_tz", &DuckDBNodeAddon::get_timestamp_tz),
      InstanceMethod("get_timestamp_tz_ns", &DuckDBNodeAddon::get_timestamp_tz_ns),
      InstanceMethod("get_timestamp_s", &DuckDBNodeAddon::get_timestamp_s),
      InstanceMethod("get_timestamp_ms", &DuckDBNodeAddon::get_timestamp_ms),
      InstanceMethod("get_timestamp_ns", &DuckDBNodeAddon::get_timestamp_ns),
      InstanceMethod("get_interval", &DuckDBNodeAddon::get_interval),
      InstanceMethod("get_value_type", &DuckDBNodeAddon::get_value_type),
      InstanceMethod("get_blob", &DuckDBNodeAddon::get_blob),
      InstanceMethod("get_bit", &DuckDBNodeAddon::get_bit),
      InstanceMethod("get_uuid", &DuckDBNodeAddon::get_uuid),
      InstanceMethod("get_varchar", &DuckDBNodeAddon::get_varchar),
      InstanceMethod("create_struct_value", &DuckDBNodeAddon::create_struct_value),
      InstanceMethod("create_list_value", &DuckDBNodeAddon::create_list_value),
      InstanceMethod("create_array_value", &DuckDBNodeAddon::create_array_value),
      InstanceMethod("create_map_value", &DuckDBNodeAddon::create_map_value),
      InstanceMethod("create_union_value", &DuckDBNodeAddon::create_union_value),
      InstanceMethod("get_map_size", &DuckDBNodeAddon::get_map_size),
      InstanceMethod("get_map_key", &DuckDBNodeAddon::get_map_key),
      InstanceMethod("get_map_value", &DuckDBNodeAddon::get_map_value),
      InstanceMethod("is_null_value", &DuckDBNodeAddon::is_null_value),
      InstanceMethod("create_null_value", &DuckDBNodeAddon::create_null_value),
      InstanceMethod("get_list_size", &DuckDBNodeAddon::get_list_size),
      InstanceMethod("get_list_child", &DuckDBNodeAddon::get_list_child),
      InstanceMethod("create_enum_value", &DuckDBNodeAddon::create_enum_value),
      InstanceMethod("get_enum_value", &DuckDBNodeAddon::get_enum_value),
      InstanceMethod("get_struct_child", &DuckDBNodeAddon::get_struct_child),

      InstanceMethod("create_vector", &DuckDBNodeAddon::create_vector),
      InstanceMethod("vector_get_column_type", &DuckDBNodeAddon::vector_get_column_type),
      InstanceMethod("vector_get_data", &DuckDBNodeAddon::vector_get_data),
      InstanceMethod("vector_get_validity", &DuckDBNodeAddon::vector_get_validity),
      InstanceMethod("vector_ensure_validity_writable", &DuckDBNodeAddon::vector_ensure_validity_writable),
      InstanceMethod("vector_assign_string_element", &DuckDBNodeAddon::vector_assign_string_element),
      InstanceMethod("vector_assign_string_element_len", &DuckDBNodeAddon::vector_assign_string_element_len),
      InstanceMethod("list_vector_get_child", &DuckDBNodeAddon::list_vector_get_child),
      InstanceMethod("list_vector_get_size", &DuckDBNodeAddon::list_vector_get_size),
      InstanceMethod("list_vector_set_size", &DuckDBNodeAddon::list_vector_set_size),
      InstanceMethod("list_vector_reserve", &DuckDBNodeAddon::list_vector_reserve),
      InstanceMethod("struct_vector_get_child", &DuckDBNodeAddon::struct_vector_get_child),
      InstanceMethod("array_vector_get_child", &DuckDBNodeAddon::array_vector_get_child),
      InstanceMethod("vector_reference_value", &DuckDBNodeAddon::vector_reference_value),
      InstanceMethod("validity_row_is_valid", &DuckDBNodeAddon::validity_row_is_valid),
      InstanceMethod("validity_set_row_validity", &DuckDBNodeAddon::validity_set_row_validity),
      InstanceMethod("validity_set_row_invalid", &DuckDBNodeAddon::validity_set_row_invalid),
      InstanceMethod("validity_set_row_valid", &DuckDBNodeAddon::validity_set_row_valid),

      InstanceMethod("vector_get_string_data", &DuckDBNodeAddon::vector_get_string_data),
      InstanceMethod("copy_data_to_vector", &DuckDBNodeAddon::copy_data_to_vector),
      InstanceMethod("copy_data_to_vector_validity", &DuckDBNodeAddon::copy_data_to_vector_validity),
    });
  }

  ~DuckDBNodeAddon() {
    // Runs on the JS thread when the env is torn down, which is what matters for
    // worker threads. Node may skip instance data finalizers for the main env at
    // process exit; that is harmless, since the reaper's thread-safe function is
    // unref'd and so never holds the process open. After shutdown, references
    // still held by DuckDB can no longer be reaped and are leaked instead.
    ref_reaper->Shutdown();
  }

private:

  // Destroys user-object references on the JS thread, whatever thread DuckDB's
  // delete callbacks run on. See napi_ref_reaper.h.
  std::shared_ptr<NapiRefReaper> ref_reaper;

  // DUCKDB_C_API duckdb_date_struct duckdb_from_date(duckdb_date date);
  // function from_date(date: Date_): DateParts
  Napi::Value from_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto date_obj = info[0].As<Napi::Object>();
    auto date = GetDateFromObject(env, date_obj);
    auto date_parts = duckdb_from_date(date);
    return MakeDatePartsObject(env, date_parts);
  }

  // DUCKDB_C_API duckdb_date duckdb_to_date(duckdb_date_struct date);
  // function to_date(parts: DateParts): Date_
  Napi::Value to_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto date_parts_obj = info[0].As<Napi::Object>();
    auto date_parts = GetDatePartsFromObject(env, date_parts_obj);
    auto date = duckdb_to_date(date_parts);
    return MakeDateObject(env, date);
  }

  // DUCKDB_C_API bool duckdb_is_finite_date(duckdb_date date);
  // function is_finite_date(date: Date_): boolean
  Napi::Value is_finite_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto date_obj = info[0].As<Napi::Object>();
    auto date = GetDateFromObject(env, date_obj);
    auto is_finite = duckdb_is_finite_date(date);
    return Napi::Boolean::New(env, is_finite);
  }

  // DUCKDB_C_API duckdb_time_struct duckdb_from_time(duckdb_time time);
  // function from_time(time: Time): TimeParts
  Napi::Value from_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto time_obj = info[0].As<Napi::Object>();
    auto time = GetTimeFromObject(env, time_obj);
    auto time_parts = duckdb_from_time(time);
    return MakeTimePartsObject(env, time_parts);
  }

  // DUCKDB_C_API duckdb_time_tz duckdb_create_time_tz(int64_t micros, int32_t offset);
  // function create_time_tz(micros: number, offset: number): TimeTZ
  Napi::Value create_time_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto micros = GetTimeTZMicrosFromNumber(env, info[0].As<Napi::Number>(), "micros");
    auto offset = GetTimeTZOffsetFromNumber(env, info[1].As<Napi::Number>(), "offset");
    auto time_tz = duckdb_create_time_tz(micros, offset);
    return MakeTimeTZObject(env, time_tz);
  }

  // DUCKDB_C_API duckdb_time_tz_struct duckdb_from_time_tz(duckdb_time_tz micros);
  // function from_time_tz(time_tz: TimeTZ): TimeTZParts
  Napi::Value from_time_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto time_tz_obj = info[0].As<Napi::Object>();
    auto time_tz = GetTimeTZFromObject(env, time_tz_obj);
    auto time_tz_parts = duckdb_from_time_tz(time_tz);
    return MakeTimeTZPartsObject(env, time_tz_parts);
  }

  // DUCKDB_C_API duckdb_time duckdb_to_time(duckdb_time_struct time);
  // function to_time(parts: TimeParts): Time
  Napi::Value to_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto time_parts_obj = info[0].As<Napi::Object>();
    auto time_parts = GetTimePartsFromObject(env, time_parts_obj);
    auto time = duckdb_to_time(time_parts);
    return MakeTimeObject(env, time);
  }

  // DUCKDB_C_API duckdb_timestamp_struct duckdb_from_timestamp(duckdb_timestamp ts);
  // function from_timestamp(timestamp: Timestamp): TimestampParts
  Napi::Value from_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_obj = info[0].As<Napi::Object>();
    auto timestamp = GetTimestampFromObject(env, timestamp_obj);
    auto timestamp_parts = duckdb_from_timestamp(timestamp);
    return MakeTimestampPartsObject(env, timestamp_parts);
  }

  // DUCKDB_C_API duckdb_timestamp duckdb_to_timestamp(duckdb_timestamp_struct ts);
  // function to_timestamp(parts: TimestampParts): Timestamp
  Napi::Value to_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_parts_obj = info[0].As<Napi::Object>();
    auto timestamp_parts = GetTimestampPartsFromObject(env, timestamp_parts_obj);
    auto timestamp = duckdb_to_timestamp(timestamp_parts);
    return MakeTimestampObject(env, timestamp);
  }

  // DUCKDB_C_API bool duckdb_is_finite_timestamp(duckdb_timestamp ts);
  // function is_finite_timestamp(timestamp: Timestamp): boolean
  Napi::Value is_finite_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_obj = info[0].As<Napi::Object>();
    auto timestamp = GetTimestampFromObject(env, timestamp_obj);
    auto is_finite = duckdb_is_finite_timestamp(timestamp);
    return Napi::Boolean::New(env, is_finite);
  }

  // DUCKDB_C_API bool duckdb_is_finite_timestamp_s(duckdb_timestamp_s ts);
  // function is_finite_timestamp_s(timestampSeconds: TimestampSeconds): boolean
  Napi::Value is_finite_timestamp_s(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_s_obj = info[0].As<Napi::Object>();
    auto timestamp_s = GetTimestampSecondsFromObject(env, timestamp_s_obj);
    auto is_finite = duckdb_is_finite_timestamp_s(timestamp_s);
    return Napi::Boolean::New(env, is_finite);
  }

  // DUCKDB_C_API bool duckdb_is_finite_timestamp_ms(duckdb_timestamp_ms ts);
  // function is_finite_timestamp_ms(timestampMilliseconds: TimestampMilliseconds): boolean
  Napi::Value is_finite_timestamp_ms(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_ms_obj = info[0].As<Napi::Object>();
    auto timestamp_ms = GetTimestampMillisecondsFromObject(env, timestamp_ms_obj);
    auto is_finite = duckdb_is_finite_timestamp_ms(timestamp_ms);
    return Napi::Boolean::New(env, is_finite);
  }

  // DUCKDB_C_API bool duckdb_is_finite_timestamp_ns(duckdb_timestamp_ns ts);
  // function is_finite_timestamp_ns(timestampNanoseconds: TimestampNanoseconds): boolean
  Napi::Value is_finite_timestamp_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto timestamp_ns_obj = info[0].As<Napi::Object>();
    auto timestamp_ns = GetTimestampNanosecondsFromObject(env, timestamp_ns_obj);
    auto is_finite = duckdb_is_finite_timestamp_ns(timestamp_ns);
    return Napi::Boolean::New(env, is_finite);
  }

  // DUCKDB_C_API double duckdb_hugeint_to_double(duckdb_hugeint val);
  // function hugeint_to_double(hugeint: bigint): number
  Napi::Value hugeint_to_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bigint = info[0].As<Napi::BigInt>();
    auto hugeint = GetHugeIntFromBigInt(env, bigint);
    auto output_double = duckdb_hugeint_to_double(hugeint);
    return Napi::Number::New(env, output_double);
  }

  // DUCKDB_C_API duckdb_hugeint duckdb_double_to_hugeint(double val);
  // function double_to_hugeint(double: number): bigint
  Napi::Value double_to_hugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_double = info[0].As<Napi::Number>().DoubleValue();
    auto hugeint = duckdb_double_to_hugeint(input_double);
    return MakeBigIntFromHugeInt(env, hugeint);
  }

  // DUCKDB_C_API double duckdb_uhugeint_to_double(duckdb_uhugeint val);
  // function uhugeint_to_double(uhugeint: bigint): number
  Napi::Value uhugeint_to_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bigint = info[0].As<Napi::BigInt>();
    auto uhugeint = GetUHugeIntFromBigInt(env, bigint);
    auto output_double = duckdb_uhugeint_to_double(uhugeint);
    return Napi::Number::New(env, output_double);
  }

  // DUCKDB_C_API duckdb_uhugeint duckdb_double_to_uhugeint(double val);
  // function double_to_uhugeint(double: number): bigint
  Napi::Value double_to_uhugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_double = info[0].As<Napi::Number>().DoubleValue();
    auto uhugeint = duckdb_double_to_uhugeint(input_double);
    return MakeBigIntFromUHugeInt(env, uhugeint);
  }

  // DUCKDB_C_API duckdb_decimal duckdb_double_to_decimal(double val, uint8_t width, uint8_t scale);
  // function double_to_decimal(double: number, width: number, scale: number): Decimal
  Napi::Value double_to_decimal(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_double = info[0].As<Napi::Number>().DoubleValue();
    auto width = GetUInt8FromNumber(env, info[1].As<Napi::Number>(), "width");
    auto scale = GetUInt8FromNumber(env, info[2].As<Napi::Number>(), "scale");
    auto decimal = duckdb_double_to_decimal(input_double, width, scale);
    return MakeDecimalObject(env, decimal);
  }

  // DUCKDB_C_API double duckdb_decimal_to_double(duckdb_decimal val);
  // function decimal_to_double(decimal: Decimal): number
  Napi::Value decimal_to_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto decimal_obj = info[0].As<Napi::Object>();
    auto decimal = GetDecimalFromObject(env, decimal_obj);
    auto output_double = duckdb_decimal_to_double(decimal);
    return Napi::Number::New(env, output_double);
  }

  // DUCKDB_C_API duckdb_aggregate_function duckdb_create_aggregate_function(void);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_destroy_aggregate_function(duckdb_aggregate_function *aggregate_function);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_name(duckdb_aggregate_function aggregate_function, const char *name);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_add_parameter(duckdb_aggregate_function aggregate_function, duckdb_logical_type type);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_return_type(duckdb_aggregate_function aggregate_function, duckdb_logical_type type);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_functions(duckdb_aggregate_function aggregate_function, duckdb_aggregate_state_size state_size, duckdb_aggregate_init_t state_init, duckdb_aggregate_update_t update, duckdb_aggregate_combine_t combine, duckdb_aggregate_finalize_t finalize);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_destructor(duckdb_aggregate_function aggregate_function, duckdb_aggregate_destroy_t destroy);
  // TODO aggregate function

  // DUCKDB_C_API duckdb_state duckdb_register_aggregate_function(duckdb_connection con, duckdb_aggregate_function aggregate_function);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_special_handling(duckdb_aggregate_function aggregate_function);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_extra_info(duckdb_aggregate_function aggregate_function, void *extra_info, duckdb_delete_callback_t destroy);
  // TODO aggregate function

  // DUCKDB_C_API void *duckdb_aggregate_function_get_extra_info(duckdb_function_info info);
  // TODO aggregate function

  // DUCKDB_C_API void duckdb_aggregate_function_set_error(duckdb_function_info info, const char *error);
  // TODO aggregate function

  // DUCKDB_C_API duckdb_aggregate_function_set duckdb_create_aggregate_function_set(const char *name);
  // TODO aggregate function set

  // DUCKDB_C_API void duckdb_destroy_aggregate_function_set(duckdb_aggregate_function_set *aggregate_function_set);
  // TODO aggregate function set

  // DUCKDB_C_API duckdb_state duckdb_add_aggregate_function_to_set(duckdb_aggregate_function_set set, duckdb_aggregate_function function);
  // TODO aggregate function set

  // DUCKDB_C_API duckdb_state duckdb_register_aggregate_function_set(duckdb_connection con, duckdb_aggregate_function_set set);
  // TODO aggregate function set

  // DUCKDB_C_API duckdb_state duckdb_appender_create(duckdb_connection connection, const char *schema, const char *table, duckdb_appender *out_appender);
  // function appender_create(connection: Connection, schema: string | null, table: string): Appender
  Napi::Value appender_create(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    if (!connection) {
      throw Napi::Error::New(env, "Failed to create appender: connection disconnected");
    }
    std::string schema = info[1].IsNull() ? std::string() : info[1].As<Napi::String>();
    std::string table = info[2].As<Napi::String>();
    duckdb_appender appender;
    if (
      duckdb_appender_create(
        connection,
        info[1].IsNull() ? nullptr : schema.c_str(),
        table.c_str(),
        &appender
      )
    ) {
      std::string error = duckdb_appender_error(appender);
      duckdb_appender_destroy(&appender);
      throw Napi::Error::New(env, error);
    }
    return CreateExternalForAppender(env, appender);
  }

  // DUCKDB_C_API duckdb_state duckdb_appender_create_ext(duckdb_connection connection, const char *catalog, const char *schema, const char *table, duckdb_appender *out_appender);
  // function appender_create_ext(connection: Connection, catalog: string | null, schema: string | null, table: string): Appender
  Napi::Value appender_create_ext(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    if (!connection) {
      throw Napi::Error::New(env, "Failed to create appender: connection disconnected");
    }
    std::string catalog = info[1].IsNull() ? std::string() : info[1].As<Napi::String>();
    std::string schema = info[2].IsNull() ? std::string() : info[2].As<Napi::String>();
    std::string table = info[3].As<Napi::String>();
    duckdb_appender appender;
    if (
      duckdb_appender_create_ext(
        connection,
        info[1].IsNull() ? nullptr : catalog.c_str(),
        info[2].IsNull() ? nullptr : schema.c_str(),
        table.c_str(),
        &appender
      )
    ) {
      std::string error = duckdb_appender_error(appender);
      duckdb_appender_destroy(&appender);
      throw Napi::Error::New(env, error);
    }
    return CreateExternalForAppender(env, appender);
  }

  // DUCKDB_C_API duckdb_state duckdb_appender_create_query(duckdb_connection connection, const char *query, idx_t column_count, duckdb_logical_type *types, const char *table_name, const char **column_names, duckdb_appender *out_appender);
  // TODO appender create query

  // DUCKDB_C_API idx_t duckdb_appender_column_count(duckdb_appender appender);
  // function appender_column_count(appender: Appender): number
  Napi::Value appender_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto column_count = duckdb_appender_column_count(appender);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_appender_column_type(duckdb_appender appender, idx_t col_idx);
  // function appender_column_type(appender: Appender, column_index: number): LogicalType
  Napi::Value appender_column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto logical_type = duckdb_appender_column_type(appender, column_index);
    if (!logical_type) {
      ThrowIndexOutOfRange(env, column_index, duckdb_appender_column_count(appender), "column");
    }
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API duckdb_error_data duckdb_appender_error_data(duckdb_appender appender);
  // TODO appender error data

  // DUCKDB_C_API duckdb_state duckdb_appender_flush(duckdb_appender appender);
  // function appender_flush(appender: Appender): void
  Napi::Value appender_flush_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_appender_flush(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_appender_clear(duckdb_appender appender);
  // function appender_clear(appender: Appender): void
  Napi::Value appender_clear(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_appender_clear(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_appender_close(duckdb_appender appender);
  // function appender_close(appender: Appender): void
  Napi::Value appender_close_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_appender_close(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_appender_destroy(duckdb_appender *appender);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_state duckdb_appender_add_column(duckdb_appender appender, const char *name);
  // TODO appender columns

  // DUCKDB_C_API duckdb_state duckdb_appender_clear_columns(duckdb_appender appender);
  // TODO appender columns

  // DUCKDB_C_API duckdb_state duckdb_appender_begin_row(duckdb_appender appender);
  // not exposed: no-op

  // DUCKDB_C_API duckdb_state duckdb_appender_end_row(duckdb_appender appender);
  // function appender_end_row(appender: Appender): void
  Napi::Value appender_end_row(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_appender_end_row(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_default(duckdb_appender appender);
  // function append_default(appender: Appender): void
  Napi::Value append_default(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_append_default(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_default_to_chunk(duckdb_appender appender, duckdb_data_chunk chunk, idx_t col, idx_t row);
  // TODO appender default

  // DUCKDB_C_API duckdb_state duckdb_append_bool(duckdb_appender appender, bool value);
  // function append_bool(appender: Appender, bool: boolean): void
  Napi::Value append_bool(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto bool_value = info[1].As<Napi::Boolean>();
    if (duckdb_append_bool(appender, bool_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_int8(duckdb_appender appender, int8_t value);
  // function append_int8(appender: Appender, int8: number): void
  Napi::Value append_int8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto int8_value = GetInt8FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_int8(appender, int8_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_int16(duckdb_appender appender, int16_t value);
  // function append_int16(appender: Appender, int16: number): void
  Napi::Value append_int16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto int16_value = GetInt16FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_int16(appender, int16_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_int32(duckdb_appender appender, int32_t value);
  // function append_int32(appender: Appender, int32: number): void
  Napi::Value append_int32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto int32_value = GetInt32FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_int32(appender, int32_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_int64(duckdb_appender appender, int64_t value);
  // function append_int64(appender: Appender, int64: bigint): void
  Napi::Value append_int64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    bool lossless;
    auto int64_value = info[1].As<Napi::BigInt>().Int64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of int64 range");
    }
    if (duckdb_append_int64(appender, int64_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_hugeint(duckdb_appender appender, duckdb_hugeint value);
  // function append_hugeint(appender: Appender, hugeint: bigint): void
  Napi::Value append_hugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto bigint = info[1].As<Napi::BigInt>();
    auto hugeint_value = GetHugeIntFromBigInt(env, bigint);
    if (duckdb_append_hugeint(appender, hugeint_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_uint8(duckdb_appender appender, uint8_t value);
  // function append_uint8(appender: Appender, uint8: number): void
  Napi::Value append_uint8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto uint8_value = GetUInt8FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_uint8(appender, uint8_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_uint16(duckdb_appender appender, uint16_t value);
  // function append_uint16(appender: Appender, uint16: number): void
  Napi::Value append_uint16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto uint16_value = GetUInt16FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_uint16(appender, uint16_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_uint32(duckdb_appender appender, uint32_t value);
  // function append_uint32(appender: Appender, uint32: number): void
  Napi::Value append_uint32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto uint32_value = GetUInt32FromNumber(env, info[1].As<Napi::Number>());
    if (duckdb_append_uint32(appender, uint32_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_uint64(duckdb_appender appender, uint64_t value);
  // function append_uint64(appender: Appender, uint64: bigint): void
  Napi::Value append_uint64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    bool lossless;
    auto uint64_value = info[1].As<Napi::BigInt>().Uint64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of uint64 range");
    }
    if (duckdb_append_uint64(appender, uint64_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_uhugeint(duckdb_appender appender, duckdb_uhugeint value);
  // function append_uhugeint(appender: Appender, uhugeint: bigint): void
  Napi::Value append_uhugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto bigint = info[1].As<Napi::BigInt>();
    auto uhugeint_value = GetUHugeIntFromBigInt(env, bigint);
    if (duckdb_append_uhugeint(appender, uhugeint_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_float(duckdb_appender appender, float value);
  // function append_float(appender: Appender, float: number): void
  Napi::Value append_float(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto float_value = info[1].As<Napi::Number>().FloatValue();
    if (duckdb_append_float(appender, float_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_double(duckdb_appender appender, double value);
  // function append_double(appender: Appender, double: number): void
  Napi::Value append_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto double_value = info[1].As<Napi::Number>().DoubleValue();
    if (duckdb_append_double(appender, double_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_date(duckdb_appender appender, duckdb_date value);
  // function append_date(appender: Appender, date: Date_): void
  Napi::Value append_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto date_value = GetDateFromObject(env, info[1].As<Napi::Object>());
    if (duckdb_append_date(appender, date_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_time(duckdb_appender appender, duckdb_time value);
  // function append_time(appender: Appender, time: Time): void
  Napi::Value append_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto time_value = GetTimeFromObject(env, info[1].As<Napi::Object>());
    if (duckdb_append_time(appender, time_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_timestamp(duckdb_appender appender, duckdb_timestamp value);
  // function append_timestamp(appender: Appender, timestamp: Timestamp): void
  Napi::Value append_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto timestamp_value = GetTimestampFromObject(env, info[1].As<Napi::Object>());
    if (duckdb_append_timestamp(appender, timestamp_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_interval(duckdb_appender appender, duckdb_interval value);
  // function append_interval(appender: Appender, interval: Interval): void
  Napi::Value append_interval(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto interval_value = GetIntervalFromObject(env, info[1].As<Napi::Object>());
    if (duckdb_append_interval(appender, interval_value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_varchar(duckdb_appender appender, const char *val);
  // function append_varchar(appender: Appender, varchar: string): void
  Napi::Value append_varchar(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    std::string str = info[1].As<Napi::String>();
    if (duckdb_append_varchar_length(appender, str.c_str(), str.size())) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_varchar_length(duckdb_appender appender, const char *val, idx_t length);
  // not exposed: JS string includes length

  // DUCKDB_C_API duckdb_state duckdb_append_blob(duckdb_appender appender, const void *data, idx_t length);
  // function append_blob(appender: Appender, data: Uint8Array): void
  Napi::Value append_blob(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto array = info[1].As<Napi::Uint8Array>();
    auto data = reinterpret_cast<void*>(array.Data());
    auto length = array.ByteLength();
    if (duckdb_append_blob(appender, data, length)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_null(duckdb_appender appender);
  // function append_null(appender: Appender): void
  Napi::Value append_null(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    if (duckdb_append_null(appender)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_value(duckdb_appender appender, duckdb_value value);
  // function append_value(appender: Appender, value: Value): void
  Napi::Value append_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto value = GetValueFromExternal(env, info[1]);
    if (duckdb_append_value(appender, value)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_append_data_chunk(duckdb_appender appender, duckdb_data_chunk chunk);
  // function append_data_chunk(appender: Appender, chunk: DataChunk): void
  Napi::Value append_data_chunk(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto appender = GetAppenderFromExternal(env, info[0]);
    auto chunk = GetDataChunkFromExternal(env, info[1]);
    if (duckdb_append_data_chunk(appender, chunk)) {
      throw Napi::Error::New(env, duckdb_appender_error(appender));
    }
    return env.Undefined();
  }

  // #ifndef DUCKDB_API_NO_DEPRECATED

  // DUCKDB_C_API const char *duckdb_appender_error(duckdb_appender appender);
  // not exposed: other appender functions throw

  // #endif

  // DUCKDB_C_API duckdb_error_data duckdb_to_arrow_schema(duckdb_arrow_options arrow_options, duckdb_logical_type *types, const char **names, idx_t column_count, struct ArrowSchema *out_schema);
  // TODO arrow

  // DUCKDB_C_API duckdb_error_data duckdb_data_chunk_to_arrow(duckdb_arrow_options arrow_options, duckdb_data_chunk chunk, struct ArrowArray *out_arrow_array);
  // TODO arrow

  // DUCKDB_C_API duckdb_error_data duckdb_schema_from_arrow(duckdb_connection connection, struct ArrowSchema *schema, duckdb_arrow_converted_schema *out_types);
  // TODO arrow

  // DUCKDB_C_API duckdb_error_data duckdb_data_chunk_from_arrow(duckdb_connection connection, struct ArrowArray *arrow_array, duckdb_arrow_converted_schema converted_schema, duckdb_data_chunk *out_chunk);
  // TODO arrow

  // DUCKDB_C_API void duckdb_destroy_arrow_converted_schema(duckdb_arrow_converted_schema *arrow_converted_schema);
  // TODO arrow

  // #ifndef DUCKDB_API_NO_DEPRECATED

  // DUCKDB_C_API duckdb_state duckdb_query_arrow(duckdb_connection connection, const char *query, duckdb_arrow *out_result);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_query_arrow_schema(duckdb_arrow result, duckdb_arrow_schema *out_schema);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_prepared_arrow_schema(duckdb_prepared_statement prepared, duckdb_arrow_schema *out_schema);
  // deprecated

  // DUCKDB_C_API void duckdb_result_arrow_array(duckdb_result result, duckdb_data_chunk chunk, duckdb_arrow_array *out_array);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_query_arrow_array(duckdb_arrow result, duckdb_arrow_array *out_array);
  // deprecated

  // DUCKDB_C_API idx_t duckdb_arrow_column_count(duckdb_arrow result);
  // deprecated

  // DUCKDB_C_API idx_t duckdb_arrow_row_count(duckdb_arrow result);
  // deprecated

  // DUCKDB_C_API idx_t duckdb_arrow_rows_changed(duckdb_arrow result);
  // deprecated

  // DUCKDB_C_API const char *duckdb_query_arrow_error(duckdb_arrow result);
  // deprecated

  // DUCKDB_C_API void duckdb_destroy_arrow(duckdb_arrow *result);
  // deprecated

  // DUCKDB_C_API void duckdb_destroy_arrow_stream(duckdb_arrow_stream *stream_p);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_execute_prepared_arrow(duckdb_prepared_statement prepared_statement, duckdb_arrow *out_result);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_arrow_scan(duckdb_connection connection, const char *table_name, duckdb_arrow_stream arrow);
  // deprecated

  // DUCKDB_C_API duckdb_state duckdb_arrow_array_scan(duckdb_connection connection, const char *table_name, duckdb_arrow_schema arrow_schema, duckdb_arrow_array arrow_array, duckdb_arrow_stream *out_stream);
  // deprecated

  // #endif

  // DUCKDB_C_API duckdb_cast_function duckdb_create_cast_function(void);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_source_type(duckdb_cast_function cast_function, duckdb_logical_type source_type);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_target_type(duckdb_cast_function cast_function, duckdb_logical_type target_type);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_implicit_cast_cost(duckdb_cast_function cast_function, int64_t cost);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_function(duckdb_cast_function cast_function, duckdb_cast_function_t function);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_extra_info(duckdb_cast_function cast_function, void *extra_info, duckdb_delete_callback_t destroy);
  // TODO cast function

  // DUCKDB_C_API void *duckdb_cast_function_get_extra_info(duckdb_function_info info);
  // TODO cast function

  // DUCKDB_C_API duckdb_cast_mode duckdb_cast_function_get_cast_mode(duckdb_function_info info);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_error(duckdb_function_info info, const char *error);
  // TODO cast function

  // DUCKDB_C_API void duckdb_cast_function_set_row_error(duckdb_function_info info, const char *error, idx_t row, duckdb_vector output);
  // TODO cast function

  // DUCKDB_C_API duckdb_state duckdb_register_cast_function(duckdb_connection con, duckdb_cast_function cast_function);
  // TODO cast function

  // DUCKDB_C_API void duckdb_destroy_cast_function(duckdb_cast_function *cast_function);
  // TODO cast function

  // DUCKDB_C_API duckdb_catalog duckdb_client_context_get_catalog(duckdb_client_context context, const char *catalog_name);
  // function client_context_get_catalog(context: ClientContext, catalog_name: string): Catalog | null
  Napi::Value client_context_get_catalog(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto &client_context_holder = GetConnectedClientContextHolderFromExternal(env, info[0]);
    std::string catalog_name = info[1].As<Napi::String>();
    auto catalog = duckdb_client_context_get_catalog(client_context_holder->client_context, catalog_name.c_str());
    if (!catalog) {
      return env.Null();
    }
    std::string type_name = duckdb_catalog_get_type_name(catalog);
    duckdb_destroy_catalog(&catalog);
    // The name as looked up: c_str() ends it at the first null byte.
    return CreateExternalForCatalog(env, std::move(type_name), catalog_name.c_str(), client_context_holder);
  }

  // DUCKDB_C_API const char *duckdb_catalog_get_type_name(duckdb_catalog catalog);
  // function catalog_get_type_name(catalog: Catalog): string
  Napi::Value catalog_get_type_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return Napi::String::New(env, GetCatalogHolderFromExternal(env, info[0])->type_name);
  }

  // DUCKDB_C_API duckdb_catalog_entry duckdb_catalog_get_entry(duckdb_catalog catalog, duckdb_client_context context, duckdb_catalog_entry_type entry_type, const char *schema_name, const char *entry_name);
  // function catalog_get_entry(catalog: Catalog, context: ClientContext, entry_type: CatalogEntryType, schema_name: string, entry_name: string): CatalogEntry | null
  Napi::Value catalog_get_entry(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto catalog_holder_ptr = GetCatalogHolderFromExternal(env, info[0]);
    auto &client_context_holder = GetConnectedClientContextHolderFromExternal(env, info[1]);
    CheckCatalogMatchesClientContext(env, *catalog_holder_ptr, client_context_holder);
    auto context = client_context_holder->client_context;
    auto entry_type = GetUInt32FromNumber(env, info[2].As<Napi::Number>(), "entry_type");
    if (entry_type > DUCKDB_CATALOG_ENTRY_TYPE_DATABASE) {
      throw Napi::RangeError::New(env, "Invalid catalog entry type");
    }
    std::string schema_name = info[3].As<Napi::String>();
    std::string entry_name = info[4].As<Napi::String>();
    if (schema_name.find('\0') != std::string::npos || entry_name.find('\0') != std::string::npos) {
      throw Napi::Error::New(env, "Catalog entry names must not contain null bytes");
    }
    // The catalog may have been detached since; look it up again by name.
    auto destroy_catalog = [](duckdb_catalog catalog) { duckdb_destroy_catalog(&catalog); };
    std::unique_ptr<_duckdb_catalog, decltype(destroy_catalog)> current_catalog(
      duckdb_client_context_get_catalog(context, catalog_holder_ptr->name.c_str()), destroy_catalog);
    if (!current_catalog) {
      throw Napi::Error::New(env, "Catalog \"" + catalog_holder_ptr->name +
                            "\" not found; it may have been detached, or no transaction is active");
    }
    auto catalog = current_catalog.get();
    const char *unsupported_type_name = nullptr;
    switch (entry_type) {
      case DUCKDB_CATALOG_ENTRY_TYPE_INVALID:
        unsupported_type_name = "INVALID";
        break;
      case DUCKDB_CATALOG_ENTRY_TYPE_SCHEMA:
        unsupported_type_name = "SCHEMA";
        break;
      case DUCKDB_CATALOG_ENTRY_TYPE_PREPARED_STATEMENT:
        unsupported_type_name = "PREPARED_STATEMENT";
        break;
      case DUCKDB_CATALOG_ENTRY_TYPE_DATABASE:
        unsupported_type_name = "DATABASE";
        break;
    }
    // Extension catalogs may support different lookup categories.
    if (unsupported_type_name && std::string(duckdb_catalog_get_type_name(catalog)) == "duckdb") {
      throw Napi::Error::New(env, std::string("Catalog entry type ") + unsupported_type_name +
                            " is not supported by duckdb catalog lookups");
    }
    auto entry = duckdb_catalog_get_entry(catalog, context, static_cast<duckdb_catalog_entry_type>(entry_type),
                                         schema_name.c_str(), entry_name.c_str());
    if (!entry) {
      return env.Null();
    }
    // The name as DuckDB returns it, up to the first null byte.
    std::string name = duckdb_catalog_entry_get_name(entry);
    auto type = duckdb_catalog_entry_get_type(entry);
    duckdb_destroy_catalog_entry(&entry);
    return CreateExternalForCatalogEntry(env, std::move(name), type);
  }

  // DUCKDB_C_API void duckdb_destroy_catalog(duckdb_catalog *catalog);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_catalog_entry_type duckdb_catalog_entry_get_type(duckdb_catalog_entry entry);
  // function catalog_entry_get_type(entry: CatalogEntry): CatalogEntryType
  Napi::Value catalog_entry_get_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return Napi::Number::New(env, GetCatalogEntryHolderFromExternal(env, info[0])->type);
  }

  // DUCKDB_C_API const char *duckdb_catalog_entry_get_name(duckdb_catalog_entry entry);
  // function catalog_entry_get_name(entry: CatalogEntry): string
  Napi::Value catalog_entry_get_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return Napi::String::New(env, GetCatalogEntryHolderFromExternal(env, info[0])->name);
  }

  // DUCKDB_C_API void duckdb_destroy_catalog_entry(duckdb_catalog_entry *entry);
  // not exposed: destroyed in catalog_get_entry

  // DUCKDB_C_API duckdb_config_option duckdb_create_config_option(void);
  // function create_config_option(): ConfigOption
  Napi::Value create_config_option(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return CreateExternalForConfigOption(env, duckdb_create_config_option());
  }

  // DUCKDB_C_API void duckdb_destroy_config_option(duckdb_config_option *option);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API void duckdb_config_option_set_name(duckdb_config_option option, const char *name);
  // function config_option_set_name(option: ConfigOption, name: string): void
  Napi::Value config_option_set_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto option = GetConfigOptionFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    duckdb_config_option_set_name(option, name.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_config_option_set_type(duckdb_config_option option, duckdb_logical_type type);
  // function config_option_set_type(option: ConfigOption, logical_type: LogicalType): void
  Napi::Value config_option_set_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto option = GetConfigOptionFromExternal(env, info[0]);
    auto logical_type = GetLogicalTypeFromExternal(env, info[1]);
    duckdb_config_option_set_type(option, logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_config_option_set_default_value(duckdb_config_option option, duckdb_value default_value);
  // function config_option_set_default_value(option: ConfigOption, default_value: Value): void
  Napi::Value config_option_set_default_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto option = GetConfigOptionFromExternal(env, info[0]);
    auto default_value = GetValueFromExternal(env, info[1]);
    // With a type already set, the C API casts the value and lets a failed
    // cast escape as a DuckDB exception.
    try {
      duckdb_config_option_set_default_value(option, default_value);
    } catch (...) {
      throw Napi::Error::New(env, "Failed to set config option default value: it cannot be cast to the option's type");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_config_option_set_default_scope(duckdb_config_option option, duckdb_config_option_scope default_scope);
  // function config_option_set_default_scope(option: ConfigOption, default_scope: ConfigOptionScope): void
  Napi::Value config_option_set_default_scope(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto option = GetConfigOptionFromExternal(env, info[0]);
    auto default_scope = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "default_scope");
    // The C API ignores a scope it does not know, which would leave the default
    // (SESSION) in place without a word; refuse instead.
    if (default_scope < DUCKDB_CONFIG_OPTION_SCOPE_LOCAL || default_scope > DUCKDB_CONFIG_OPTION_SCOPE_GLOBAL) {
      throw Napi::RangeError::New(env, "Invalid config option scope");
    }
    duckdb_config_option_set_default_scope(option, static_cast<duckdb_config_option_scope>(default_scope));
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_config_option_set_description(duckdb_config_option option, const char *description);
  // function config_option_set_description(option: ConfigOption, description: string): void
  Napi::Value config_option_set_description(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto option = GetConfigOptionFromExternal(env, info[0]);
    std::string description = info[1].As<Napi::String>();
    duckdb_config_option_set_description(option, description.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_register_config_option(duckdb_connection connection, duckdb_config_option option);
  // function register_config_option(connection: Connection, option: ConfigOption): void
  Napi::Value register_config_option(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    auto option = GetConfigOptionFromExternal(env, info[1]);
    // The C API reports no reason. It refuses an option without a name, one
    // whose type was neither set nor inferred from a default value, and a name
    // that is already a registered option. A built-in setting's name passes:
    // SET then changes the built-in setting while reads return the new option.
    if (duckdb_register_config_option(connection, option)) {
      throw Napi::Error::New(env, "Failed to register config option: it needs a name and a type, and the name must not be a registered option");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_value duckdb_client_context_get_config_option(duckdb_client_context context, const char *name, duckdb_config_option_scope *out_scope);
  // function client_context_get_config_option(context: ClientContext, name: string): ConfigOptionValue | null
  Napi::Value client_context_get_config_option(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto context = GetClientContextFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    duckdb_config_option_scope scope;
    auto value = duckdb_client_context_get_config_option(context, name.c_str(), &scope);
    if (!value) {
      return env.Null();
    }
    auto config_option_value = Napi::Object::New(env);
    config_option_value.Set("value", CreateExternalForValue(env, value));
    config_option_value.Set("scope", Napi::Number::New(env, scope));
    return config_option_value;
  }

  // DUCKDB_C_API duckdb_profiling_info duckdb_get_profiling_info(duckdb_connection connection);
  // TODO profiling info

  // DUCKDB_C_API duckdb_value duckdb_profiling_info_get_value(duckdb_profiling_info info, const char *key);
  // TODO profiling info

  // DUCKDB_C_API duckdb_value duckdb_profiling_info_get_metrics(duckdb_profiling_info info);
  // TODO profiling info

  // DUCKDB_C_API idx_t duckdb_profiling_info_get_child_count(duckdb_profiling_info info);
  // TODO profiling info

  // DUCKDB_C_API duckdb_profiling_info duckdb_profiling_info_get_child(duckdb_profiling_info info, idx_t index);
  // TODO profiling info

  // DUCKDB_C_API duckdb_state duckdb_connect(duckdb_database database, duckdb_connection *out_connection);
  // function connect(database: Database): Promise<Connection>
  Napi::Value connect(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto databaseValue = info[0];
    auto worker = new ConnectWorker(env, databaseValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API void duckdb_interrupt(duckdb_connection connection);
  // function interrupt(connection: Connection): void
  Napi::Value interrupt(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    duckdb_interrupt(connection);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_query_progress_type duckdb_query_progress(duckdb_connection connection);
  // function query_progress(connection: Connection): QueryProgress
  Napi::Value query_progress(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    auto progress = duckdb_query_progress(connection);
    auto result = Napi::Object::New(env);
    result.Set("percentage", Napi::Number::New(env, progress.percentage));
    result.Set("rows_processed", Napi::BigInt::New(env, progress.rows_processed));
    result.Set("total_rows_to_process", Napi::BigInt::New(env, progress.total_rows_to_process));
    return result;
  }

  // DUCKDB_C_API void duckdb_disconnect(duckdb_connection *connection);
  // function disconnect(connection: Connection): void
  Napi::Value disconnect_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto &connection_holder = GetConnectionHolderFromExternal(env, info[0]);
    // A no-op if already disconnected. Deferred while a worker is using the
    // connection.
    RequestDisconnect(connection_holder.get());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_connection_get_client_context(duckdb_connection connection, duckdb_client_context *out_context);
  // function connection_get_client_context(connection: Connection): ClientContext
  Napi::Value connection_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection_holder = GetConnectionHolderFromExternal(env, info[0]);
    auto connection = GetConnectionOfHolder(*connection_holder);
    if (!connection) {
      throw Napi::Error::New(env, "Failed to get client context: connection disconnected");
    }
    duckdb_client_context client_context = nullptr;
    duckdb_connection_get_client_context(connection, &client_context);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForClientContext(env, client_context, connection_holder);
  }

  // DUCKDB_C_API void duckdb_connection_get_arrow_options(duckdb_connection connection, duckdb_arrow_options *out_arrow_options);
  // TODO arrow

  // DUCKDB_C_API idx_t duckdb_client_context_get_connection_id(duckdb_client_context context);
  // function client_context_get_connection_id(client_context: ClientContext): number
  Napi::Value client_context_get_connection_id(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto client_context = GetClientContextFromExternal(env, info[0]);
    auto id = duckdb_client_context_get_connection_id(client_context);
    return Napi::Number::New(env, id);
  }

  // DUCKDB_C_API void duckdb_destroy_client_context(duckdb_client_context *context);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API void duckdb_destroy_arrow_options(duckdb_arrow_options *arrow_options);
  // TODO arrow

  // DUCKDB_C_API duckdb_value duckdb_get_table_names(duckdb_connection connection, const char *query, bool qualified);
  // function get_table_names(connection: Connection, query: string, qualified: boolean): Value
  Napi::Value get_table_names(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connection = GetConnectionFromExternal(env, info[0]);
    std::string query = info[1].As<Napi::String>();
    auto qualified = info[2].As<Napi::Boolean>();
    auto value = duckdb_get_table_names(connection, query.c_str(), qualified);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_copy_function duckdb_create_copy_function(void);
  // function create_copy_function(): CopyFunction
  Napi::Value create_copy_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto copy_function = duckdb_create_copy_function();
    return CreateExternalForCopyFunction(env, copy_function);
  }

  // DUCKDB_C_API void duckdb_copy_function_set_name(duckdb_copy_function copy_function, const char *name);
  // function copy_function_set_name(copy_function: CopyFunction, name: string): void
  Napi::Value copy_function_set_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto copy_function = GetCopyFunctionFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    duckdb_copy_function_set_name(copy_function, name.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_extra_info(duckdb_copy_function copy_function, void *extra_info, duckdb_delete_callback_t destructor);
  // function copy_function_set_extra_info(copy_function: CopyFunction, extra_info: object): void
  Napi::Value copy_function_set_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto user_extra_info = info[1].As<Napi::Object>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetUserExtraInfo(ref_reaper, user_extra_info);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_register_copy_function(duckdb_connection connection, duckdb_copy_function copy_function);
  // function register_copy_function(connection: Connection, copy_function: CopyFunction): void
  Napi::Value register_copy_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    ref_reaper->ListenForExit();
    auto &connection_holder = GetConnectionHolderFromExternal(env, info[0]);
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[1]);
    if (duckdb_register_copy_function(GetConnectionOfHolder(*connection_holder), holder->copy_function)) {
      throw Napi::Error::New(env, "Failed to register copy function");
    }
    if (holder->internal_extra_info) {
      holder->internal_extra_info->database_record->Record(connection_holder->database_holder);
    }
    if (holder->copy_from_database_record) {
      holder->copy_from_database_record->Record(connection_holder->database_holder);
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_destroy_copy_function(duckdb_copy_function *copy_function);
  // function destroy_copy_function_sync(copy_function: CopyFunction): void
  Napi::Value destroy_copy_function_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetCopyFunctionHolderFromExternal(env, info[0]);
    // duckdb_destroy_copy_function is a no-op if already destroyed. It runs the
    // delete callback for the extra info, so the holder must forget it.
    duckdb_destroy_copy_function(&holder->copy_function);
    holder->internal_extra_info = nullptr;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_bind(duckdb_copy_function copy_function, duckdb_copy_function_bind_t bind);
  // function copy_function_set_bind(copy_function: CopyFunction, func: CopyFunctionBindFunction): void
  Napi::Value copy_function_set_bind(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetBindFunction(env, func);
    duckdb_copy_function_set_bind(holder->copy_function, &CopyFunctionBindFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_bind_set_error(duckdb_copy_function_bind_info info, const char *error);
  // function copy_function_bind_set_error(bind_info: CopyFunctionBindInfo, error: string): void
  Napi::Value copy_function_bind_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_copy_function_bind_set_error(bind_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_copy_function_bind_get_extra_info(duckdb_copy_function_bind_info info);
  // function copy_function_bind_get_extra_info(bind_info: CopyFunctionBindInfo): object | undefined
  Napi::Value copy_function_bind_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetCopyFunctionInternalExtraInfoFromBindInfo(bind_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API duckdb_client_context duckdb_copy_function_bind_get_client_context(duckdb_copy_function_bind_info info);
  // function copy_function_bind_get_client_context(bind_info: CopyFunctionBindInfo): ClientContext
  Napi::Value copy_function_bind_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto client_context = duckdb_copy_function_bind_get_client_context(bind_info);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetCopyFunctionInternalExtraInfoFromBindInfo(bind_info));
  }

  // DUCKDB_C_API idx_t duckdb_copy_function_bind_get_column_count(duckdb_copy_function_bind_info info);
  // function copy_function_bind_get_column_count(bind_info: CopyFunctionBindInfo): number
  Napi::Value copy_function_bind_get_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto column_count = duckdb_copy_function_bind_get_column_count(bind_info);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_copy_function_bind_get_column_type(duckdb_copy_function_bind_info info, idx_t col_idx);
  // function copy_function_bind_get_column_type(bind_info: CopyFunctionBindInfo, column_index: number): LogicalType
  Napi::Value copy_function_bind_get_column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto logical_type = duckdb_copy_function_bind_get_column_type(bind_info, column_index);
    if (!logical_type) {
      throw Napi::Error::New(env, "Failed to get column type");
    }
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API duckdb_value duckdb_copy_function_bind_get_options(duckdb_copy_function_bind_info info);
  // function copy_function_bind_get_options(bind_info: CopyFunctionBindInfo): Value
  Napi::Value copy_function_bind_get_options(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto value = duckdb_copy_function_bind_get_options(bind_info);
    if (!value) {
      throw Napi::Error::New(env, "Failed to get options");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API void duckdb_copy_function_bind_set_bind_data(duckdb_copy_function_bind_info info, void *bind_data, duckdb_delete_callback_t destructor);
  // function copy_function_bind_set_bind_data(bind_info: CopyFunctionBindInfo, bind_data: object): void
  Napi::Value copy_function_bind_set_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetCopyFunctionBindInfoFromExternal(env, info[0]);
    auto user_bind_data = info[1].As<Napi::Object>();
    auto internal_bind_data = new CopyFunctionInternalBindData();
    internal_bind_data->SetUserBindData(ref_reaper, user_bind_data);
    duckdb_copy_function_bind_set_bind_data(bind_info, internal_bind_data, reinterpret_cast<duckdb_delete_callback_t>(DeleteCopyFunctionInternalBindData));
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_global_init(duckdb_copy_function copy_function, duckdb_copy_function_global_init_t init);
  // function copy_function_set_global_init(copy_function: CopyFunction, func: CopyFunctionGlobalInitFunction): void
  Napi::Value copy_function_set_global_init(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetGlobalInitFunction(env, func);
    duckdb_copy_function_set_global_init(holder->copy_function, &CopyFunctionGlobalInitFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_global_init_set_error(duckdb_copy_function_global_init_info info, const char *error);
  // function copy_function_global_init_set_error(init_info: CopyFunctionGlobalInitInfo, error: string): void
  Napi::Value copy_function_global_init_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_copy_function_global_init_set_error(init_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_copy_function_global_init_get_extra_info(duckdb_copy_function_global_init_info info);
  // function copy_function_global_init_get_extra_info(init_info: CopyFunctionGlobalInitInfo): object | undefined
  Napi::Value copy_function_global_init_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetCopyFunctionInternalExtraInfoFromGlobalInitInfo(init_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API duckdb_client_context duckdb_copy_function_global_init_get_client_context(duckdb_copy_function_global_init_info info);
  // function copy_function_global_init_get_client_context(init_info: CopyFunctionGlobalInitInfo): ClientContext
  Napi::Value copy_function_global_init_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    auto client_context = duckdb_copy_function_global_init_get_client_context(init_info);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetCopyFunctionInternalExtraInfoFromGlobalInitInfo(init_info));
  }

  // DUCKDB_C_API void *duckdb_copy_function_global_init_get_bind_data(duckdb_copy_function_global_init_info info);
  // function copy_function_global_init_get_bind_data(init_info: CopyFunctionGlobalInitInfo): object | undefined
  Napi::Value copy_function_global_init_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<CopyFunctionInternalBindData*>(duckdb_copy_function_global_init_get_bind_data(init_info));
    if (!internal_data || !internal_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API const char *duckdb_copy_function_global_init_get_file_path(duckdb_copy_function_global_init_info info);
  // function copy_function_global_init_get_file_path(init_info: CopyFunctionGlobalInitInfo): string
  Napi::Value copy_function_global_init_get_file_path(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    auto file_path = duckdb_copy_function_global_init_get_file_path(init_info);
    if (!file_path) {
      throw Napi::Error::New(env, "Failed to get file path");
    }
    return Napi::String::New(env, file_path);
  }

  // DUCKDB_C_API void duckdb_copy_function_global_init_set_global_state(duckdb_copy_function_global_init_info info, void *global_state, duckdb_delete_callback_t destructor);
  // function copy_function_global_init_set_global_state(init_info: CopyFunctionGlobalInitInfo, global_state: object): void
  Napi::Value copy_function_global_init_set_global_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetCopyFunctionGlobalInitInfoFromExternal(env, info[0]);
    auto user_global_state = info[1].As<Napi::Object>();
    auto internal_global_state = new CopyFunctionInternalGlobalState();
    internal_global_state->SetUserGlobalState(ref_reaper, user_global_state);
    duckdb_copy_function_global_init_set_global_state(init_info, internal_global_state, reinterpret_cast<duckdb_delete_callback_t>(DeleteCopyFunctionInternalGlobalState));
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_sink(duckdb_copy_function copy_function, duckdb_copy_function_sink_t function);
  // function copy_function_set_sink(copy_function: CopyFunction, func: CopyFunctionSinkFunction): void
  Napi::Value copy_function_set_sink(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetSinkFunction(env, func);
    duckdb_copy_function_set_sink(holder->copy_function, &CopyFunctionSinkFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_sink_set_error(duckdb_copy_function_sink_info info, const char *error);
  // function copy_function_sink_set_error(sink_info: CopyFunctionSinkInfo, error: string): void
  Napi::Value copy_function_sink_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto sink_info = GetCopyFunctionSinkInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_copy_function_sink_set_error(sink_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_copy_function_sink_get_extra_info(duckdb_copy_function_sink_info info);
  // function copy_function_sink_get_extra_info(sink_info: CopyFunctionSinkInfo): object | undefined
  Napi::Value copy_function_sink_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto sink_info = GetCopyFunctionSinkInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetCopyFunctionInternalExtraInfoFromSinkInfo(sink_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API duckdb_client_context duckdb_copy_function_sink_get_client_context(duckdb_copy_function_sink_info info);
  // function copy_function_sink_get_client_context(sink_info: CopyFunctionSinkInfo): ClientContext
  Napi::Value copy_function_sink_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto sink_info = GetCopyFunctionSinkInfoFromExternal(env, info[0]);
    auto client_context = duckdb_copy_function_sink_get_client_context(sink_info);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetCopyFunctionInternalExtraInfoFromSinkInfo(sink_info));
  }

  // DUCKDB_C_API void *duckdb_copy_function_sink_get_bind_data(duckdb_copy_function_sink_info info);
  // function copy_function_sink_get_bind_data(sink_info: CopyFunctionSinkInfo): object | undefined
  Napi::Value copy_function_sink_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto sink_info = GetCopyFunctionSinkInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<CopyFunctionInternalBindData*>(duckdb_copy_function_sink_get_bind_data(sink_info));
    if (!internal_data || !internal_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_copy_function_sink_get_global_state(duckdb_copy_function_sink_info info);
  // function copy_function_sink_get_global_state(sink_info: CopyFunctionSinkInfo): object | undefined
  Napi::Value copy_function_sink_get_global_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto sink_info = GetCopyFunctionSinkInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<CopyFunctionInternalGlobalState*>(duckdb_copy_function_sink_get_global_state(sink_info));
    if (!internal_data || !internal_data->user_global_state_ref) {
      return env.Undefined();
    }
    return internal_data->user_global_state_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_finalize(duckdb_copy_function copy_function, duckdb_copy_function_finalize_t finalize);
  // function copy_function_set_finalize(copy_function: CopyFunction, func: CopyFunctionFinalizeFunction): void
  Napi::Value copy_function_set_finalize(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetFinalizeFunction(env, func);
    duckdb_copy_function_set_finalize(holder->copy_function, &CopyFunctionFinalizeFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_copy_function_finalize_set_error(duckdb_copy_function_finalize_info info, const char *error);
  // function copy_function_finalize_set_error(finalize_info: CopyFunctionFinalizeInfo, error: string): void
  Napi::Value copy_function_finalize_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto finalize_info = GetCopyFunctionFinalizeInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_copy_function_finalize_set_error(finalize_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_copy_function_finalize_get_extra_info(duckdb_copy_function_finalize_info info);
  // function copy_function_finalize_get_extra_info(finalize_info: CopyFunctionFinalizeInfo): object | undefined
  Napi::Value copy_function_finalize_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto finalize_info = GetCopyFunctionFinalizeInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetCopyFunctionInternalExtraInfoFromFinalizeInfo(finalize_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API duckdb_client_context duckdb_copy_function_finalize_get_client_context(duckdb_copy_function_finalize_info info);
  // function copy_function_finalize_get_client_context(finalize_info: CopyFunctionFinalizeInfo): ClientContext
  Napi::Value copy_function_finalize_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto finalize_info = GetCopyFunctionFinalizeInfoFromExternal(env, info[0]);
    auto client_context = duckdb_copy_function_finalize_get_client_context(finalize_info);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetCopyFunctionInternalExtraInfoFromFinalizeInfo(finalize_info));
  }

  // DUCKDB_C_API void *duckdb_copy_function_finalize_get_bind_data(duckdb_copy_function_finalize_info info);
  // function copy_function_finalize_get_bind_data(finalize_info: CopyFunctionFinalizeInfo): object | undefined
  Napi::Value copy_function_finalize_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto finalize_info = GetCopyFunctionFinalizeInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<CopyFunctionInternalBindData*>(duckdb_copy_function_finalize_get_bind_data(finalize_info));
    if (!internal_data || !internal_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_copy_function_finalize_get_global_state(duckdb_copy_function_finalize_info info);
  // function copy_function_finalize_get_global_state(finalize_info: CopyFunctionFinalizeInfo): object | undefined
  Napi::Value copy_function_finalize_get_global_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto finalize_info = GetCopyFunctionFinalizeInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<CopyFunctionInternalGlobalState*>(duckdb_copy_function_finalize_get_global_state(finalize_info));
    if (!internal_data || !internal_data->user_global_state_ref) {
      return env.Undefined();
    }
    return internal_data->user_global_state_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_copy_function_set_copy_from_function(duckdb_copy_function copy_function, duckdb_table_function table_function);
  // function copy_function_set_copy_from_function(copy_function: CopyFunction, table_function: TableFunction): void
  Napi::Value copy_function_set_copy_from_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveCopyFunctionHolderFromExternal(env, info[0]);
    auto table_function_holder = GetLiveTableFunctionHolderFromExternal(env, info[1]);
    duckdb_copy_function_set_copy_from_function(holder->copy_function, table_function_holder->table_function);
    if (table_function_holder->internal_extra_info) {
      holder->copy_from_database_record = table_function_holder->internal_extra_info->database_record;
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_data_chunk duckdb_create_data_chunk(duckdb_logical_type *types, idx_t column_count);
  // function create_data_chunk(logical_types: readonly LogicalType[]): DataChunk
  Napi::Value create_data_chunk(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto types_array = info[0].As<Napi::Array>();
    auto types_count = types_array.Length();
    // If there are no types, we still need a valid data pointer, so create a single element vector containing a null.
    std::vector<duckdb_logical_type> types(types_count > 0 ? types_count : 1);
    types[0] = nullptr;
    for (uint32_t i = 0; i < types_count; i++) {
      types[i] = GetLogicalTypeFromExternal(env, types_array.Get(i));
      CheckChunkVectorSize(env, types[i]);
    }
    auto data_chunk = duckdb_create_data_chunk(types.data(), types_count);
    // Returns null for a column type it will not accept (ANY, for one),
    // rather than reporting the refusal. Wrapping that null would hand JS a
    // handle that looks like an empty chunk -- duckdb_data_chunk_get_column_count
    // reads it as zero columns -- and crashes on first real use.
    if (!data_chunk) {
      throw Napi::Error::New(env, "Failed to create data chunk. One or more column types are not supported.");
    }
    ZeroDataChunkStringData(data_chunk, duckdb_vector_size());
    return CreateExternalForCreatedDataChunk(env, data_chunk);
  }

  // DUCKDB_C_API void duckdb_destroy_data_chunk(duckdb_data_chunk *chunk);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API void duckdb_data_chunk_reset(duckdb_data_chunk chunk);
  // function data_chunk_reset(chunk: DataChunk): void
  Napi::Value data_chunk_reset(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto &data_chunk_holder = GetDataChunkHolderFromExternal(env, info[0]);
    if (data_chunk_holder->input) {
      throw Napi::Error::New(env, "Cannot reset a callback's input data chunk");
    }
    CheckDataChunkVectorSizes(env, data_chunk_holder->chunk);
    duckdb_data_chunk_reset(data_chunk_holder->chunk);
    // Vectors taken from now on get the restored capacity; ones taken before
    // keep the bound they were given.
    data_chunk_holder->row_capacity = data_chunk_holder->reset_row_capacity;
    // The reset freed the strings; zeroed, their rows read as empty strings.
    ZeroDataChunkStringData(data_chunk_holder->chunk, data_chunk_holder->row_capacity);
    return env.Undefined();
  }

  // DUCKDB_C_API idx_t duckdb_data_chunk_get_column_count(duckdb_data_chunk chunk);
  // function data_chunk_get_column_count(chunk: DataChunk): number
  Napi::Value data_chunk_get_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto chunk = GetDataChunkFromExternal(env, info[0]);
    auto column_count = duckdb_data_chunk_get_column_count(chunk);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API duckdb_vector duckdb_data_chunk_get_vector(duckdb_data_chunk chunk, idx_t col_idx);
  // function data_chunk_get_vector(chunk: DataChunk, column_index: number): Vector
  Napi::Value data_chunk_get_vector(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto &data_chunk_holder = GetDataChunkHolderFromExternal(env, info[0]);
    auto chunk = data_chunk_holder->chunk;
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto vector = duckdb_data_chunk_get_vector(chunk, column_index);
    if (!vector) {
      ThrowIndexOutOfRange(env, column_index, duckdb_data_chunk_get_column_count(chunk), "column");
    }
    return CreateExternalForDataChunkVector(env, vector, data_chunk_holder);
  }

  // DUCKDB_C_API idx_t duckdb_data_chunk_get_size(duckdb_data_chunk chunk);
  // function data_chunk_get_size(chunk: DataChunk): number
  Napi::Value data_chunk_get_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto chunk = GetDataChunkFromExternal(env, info[0]);
    auto size = duckdb_data_chunk_get_size(chunk);
    return Napi::Number::New(env, size);
  }

  // DUCKDB_C_API void duckdb_data_chunk_set_size(duckdb_data_chunk chunk, idx_t size);
  // function data_chunk_set_size(chunk: DataChunk, size: number): void
  Napi::Value data_chunk_set_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto chunk = GetDataChunkFromExternal(env, info[0]);
    auto size = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "size");
    auto old_size = duckdb_data_chunk_get_size(chunk);
    duckdb_data_chunk_set_size(chunk, size);
    // DuckDB refuses a size above the chunk's capacity without reporting it,
    // possibly after resizing some of its columns.
    if (duckdb_data_chunk_get_size(chunk) != size) {
      duckdb_data_chunk_set_size(chunk, old_size);
      throw Napi::Error::New(env,
        "Data chunk size " + std::to_string(size) + " is more than the chunk can hold");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_instance_cache duckdb_create_instance_cache(void);
  // function create_instance_cache(): InstanceCache
  Napi::Value create_instance_cache(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto instance_cache = duckdb_create_instance_cache();
    return CreateExternalForInstanceCache(env, instance_cache);
  }

  // DUCKDB_C_API duckdb_state duckdb_get_or_create_from_cache(duckdb_instance_cache instance_cache, const char *path, duckdb_database *out_database, duckdb_config config, char **out_error);
  // function get_or_create_from_cache(cache: InstanceCache, path?: string, config?: Config): Promise<Database>
  Napi::Value get_or_create_from_cache(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto instanceCacheValue = info[0];
    auto pathValue = info[1];
    auto configValue = info[2];
    std::optional<std::string> path = std::nullopt;
    if (!pathValue.IsUndefined()) {
      path = pathValue.As<Napi::String>();
    }
    auto worker = new GetOrCreateFromCacheWorker(env, instanceCacheValue, path, configValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API void duckdb_destroy_instance_cache(duckdb_instance_cache *instance_cache);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_state duckdb_open(const char *path, duckdb_database *out_database);
  // function open(path?: string, config?: Config): Promise<Database>
  Napi::Value open(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pathValue = info[0];
    auto configValue = info[1];
    std::optional<std::string> path = std::nullopt;
    if (!pathValue.IsUndefined()) {
      path = pathValue.As<Napi::String>();
    }
    auto worker = new OpenWorker(env, path, configValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API duckdb_state duckdb_open_ext(const char *path, duckdb_database *out_database, duckdb_config config, char **out_error);
  // not exposed: consolidated into open

  // DUCKDB_C_API void duckdb_close(duckdb_database *database);
  // function close(database: Database): void
  Napi::Value close_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto database_holder_ptr = GetDatabaseHolderFromExternal(env, info[0]);
    // Open file handles must not outlive the database, so close them first.
    auto error_data = CloseFileHandlesOfDatabase(database_holder_ptr.get());
    // Deferred while a connect is in flight.
    RequestDatabaseClose(database_holder_ptr.get());
    if (error_data) {
      ThrowErrorData(env, error_data, "Failed to close file");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API const char *duckdb_library_version(void);
  // function library_version(): string
  Napi::Value library_version(const Napi::CallbackInfo& info) {
    return Napi::String::New(info.Env(), duckdb_library_version());
  }

  // DUCKDB_C_API duckdb_state duckdb_create_config(duckdb_config *out_config);
  // function create_config(): Config
  Napi::Value create_config(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    duckdb_config config;
    if (duckdb_create_config(&config)) {
      duckdb_destroy_config(&config);
      throw Napi::Error::New(env, "Failed to create config");
    }
    // Set the default duckdb_api value for the bindings. Can be overridden.
    if (duckdb_set_config(config, "duckdb_api", DEFAULT_DUCKDB_API)) {
      duckdb_destroy_config(&config);
      throw Napi::Error::New(env, "Failed to set duckdb_api");
    }
    return CreateExternalForConfig(env, config);
  }

  // DUCKDB_C_API size_t duckdb_config_count(void);
  // function config_count(): number
  Napi::Value config_count(const Napi::CallbackInfo& info) {
    return Napi::Number::New(info.Env(), duckdb_config_count());
  }

  // DUCKDB_C_API duckdb_state duckdb_get_config_flag(size_t index, const char **out_name, const char **out_description);
  // function get_config_flag(index: number): ConfigFlag
  Napi::Value get_config_flag(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[0].As<Napi::Number>(), "index");
    const char *name;
    const char *description;
    if (duckdb_get_config_flag(index, &name, &description)) {
      throw Napi::Error::New(env, "Config option not found");
    }
    auto config_flag = Napi::Object::New(env);
    config_flag.Set("name", name);
    config_flag.Set("description", description);
    return config_flag;
  }

  // DUCKDB_C_API duckdb_state duckdb_set_config(duckdb_config config, const char *name, const char *option);
  // function set_config(config: Config, name: string, option: string): void
  Napi::Value set_config(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto config = GetConfigFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    std::string option = info[2].As<Napi::String>();
    if (duckdb_set_config(config, name.c_str(), option.c_str())) {
      throw Napi::Error::New(env, "Failed to set config");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_destroy_config(duckdb_config *config);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API void duckdb_destroy_expression(duckdb_expression *expr);
  // TODO expression

  // DUCKDB_C_API duckdb_logical_type duckdb_expression_return_type(duckdb_expression expr);
  // TODO expression

  // DUCKDB_C_API bool duckdb_expression_is_foldable(duckdb_expression expr);
  // TODO expression

  // DUCKDB_C_API duckdb_error_data duckdb_expression_fold(duckdb_client_context context, duckdb_expression expr, duckdb_value *out_value);
  // TODO expression

  // File system and file handle functions run on the calling thread, so they block
  // it for as long as the file system takes; hence the _sync suffix on those that
  // do I/O.

  // DUCKDB_C_API duckdb_file_system duckdb_client_context_get_file_system(duckdb_client_context context);
  // function client_context_get_file_system(context: ClientContext): FileSystem
  Napi::Value client_context_get_file_system(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto client_context_holder = GetConnectedClientContextHolderFromExternal(env, info[0]);
    auto file_system = duckdb_client_context_get_file_system(client_context_holder->client_context);
    if (!file_system) {
      throw Napi::Error::New(env, "Failed to get file system");
    }
    return CreateExternalForFileSystem(env, file_system, client_context_holder);
  }

  // DUCKDB_C_API void duckdb_destroy_file_system(duckdb_file_system *file_system);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_error_data duckdb_file_system_error_data(duckdb_file_system file_system);
  // not exposed: file_system_open_sync throws the error

  // DUCKDB_C_API duckdb_state duckdb_file_system_open(duckdb_file_system file_system, const char *path, duckdb_file_open_options options, duckdb_file_handle *out_file);
  // function file_system_open_sync(file_system: FileSystem, path: string, options: FileOpenOptions): FileHandle
  Napi::Value file_system_open_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_system_holder = GetFileSystemHolderFromExternal(env, info[0]);
    auto file_system = file_system_holder->file_system;
    auto &client_context_holder = *file_system_holder->client_context_holder;
    CheckClientContextConnected(env, client_context_holder);
    // close_sync closes every file handle, so none may be opened after it.
    auto database_holder_ptr = GetDatabaseHolderOfClientContext(client_context_holder);
    if (database_holder_ptr && database_holder_ptr->closed) {
      throw Napi::Error::New(env, "Instance closed");
    }
    std::string path = info[1].As<Napi::String>();
    if (path.find('\0') != std::string::npos) {
      throw Napi::Error::New(env, "File path must not contain null bytes");
    }
    auto options = GetFileOpenOptionsFromExternal(env, info[2]);
    duckdb_file_handle file_handle = nullptr;
    if (duckdb_file_system_open(file_system, path.c_str(), options, &file_handle)) {
      ThrowErrorData(env, duckdb_file_system_error_data(file_system), "Failed to open file");
    }
    return CreateExternalForFileHandle(env, file_handle, file_system_holder);
  }

  // DUCKDB_C_API duckdb_file_open_options duckdb_create_file_open_options(void);
  // function create_file_open_options(): FileOpenOptions
  Napi::Value create_file_open_options(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return CreateExternalForFileOpenOptions(env, duckdb_create_file_open_options());
  }

  // DUCKDB_C_API duckdb_state duckdb_file_open_options_set_flag(duckdb_file_open_options options, duckdb_file_flag flag, bool value);
  // function file_open_options_set_flag(options: FileOpenOptions, flag: FileFlag, value: boolean): void
  Napi::Value file_open_options_set_flag(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto options = GetFileOpenOptionsFromExternal(env, info[0]);
    auto flag = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "flag");
    auto value = info[2].As<Napi::Boolean>().Value();
    // duckdb only ever adds a flag, whatever the value, so false would leave it set.
    if (!value) {
      throw Napi::Error::New(env, "File flags cannot be cleared");
    }
    if (duckdb_file_open_options_set_flag(options, static_cast<duckdb_file_flag>(flag), value)) {
      throw Napi::RangeError::New(env, "Invalid file flag");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_destroy_file_open_options(duckdb_file_open_options *options);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API void duckdb_destroy_file_handle(duckdb_file_handle *file_handle);
  // not exposed: destroyed by file_handle_close_sync or in finalizer

  // DUCKDB_C_API duckdb_error_data duckdb_file_handle_error_data(duckdb_file_handle file_handle);
  // not exposed: file handle functions throw the error

  // DUCKDB_C_API int64_t duckdb_file_handle_read(duckdb_file_handle file_handle, void *buffer, int64_t size);
  // function file_handle_read_sync(file_handle: FileHandle, buffer: Uint8Array): number
  Napi::Value file_handle_read_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    auto buffer = info[1].As<Napi::Uint8Array>();
    // duckdb rejects a null buffer without setting an error, and an empty
    // Uint8Array may have one, so don't pass it on.
    if (buffer.ByteLength() == 0) {
      return Napi::Number::New(env, 0);
    }
    auto bytes_read = duckdb_file_handle_read(file_handle, buffer.Data(), static_cast<int64_t>(buffer.ByteLength()));
    if (bytes_read < 0) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to read file");
    }
    return Napi::Number::New(env, static_cast<double>(bytes_read));
  }

  // DUCKDB_C_API int64_t duckdb_file_handle_write(duckdb_file_handle file_handle, const void *buffer, int64_t size);
  // function file_handle_write_sync(file_handle: FileHandle, data: Uint8Array): number
  Napi::Value file_handle_write_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    auto data = info[1].As<Napi::Uint8Array>();
    // As for reads: an empty Uint8Array may have a null buffer, which duckdb
    // rejects without setting an error.
    if (data.ByteLength() == 0) {
      return Napi::Number::New(env, 0);
    }
    auto bytes_written = duckdb_file_handle_write(file_handle, data.Data(), static_cast<int64_t>(data.ByteLength()));
    if (bytes_written < 0) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to write file");
    }
    return Napi::Number::New(env, static_cast<double>(bytes_written));
  }

  // DUCKDB_C_API int64_t duckdb_file_handle_tell(duckdb_file_handle file_handle);
  // function file_handle_tell(file_handle: FileHandle): number
  Napi::Value file_handle_tell(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    auto position = duckdb_file_handle_tell(file_handle);
    if (position < 0) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to get file position");
    }
    return Napi::Number::New(env, static_cast<double>(position));
  }

  // DUCKDB_C_API int64_t duckdb_file_handle_size(duckdb_file_handle file_handle);
  // function file_handle_size(file_handle: FileHandle): number
  Napi::Value file_handle_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    auto size = duckdb_file_handle_size(file_handle);
    if (size < 0) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to get file size");
    }
    return Napi::Number::New(env, static_cast<double>(size));
  }

  // DUCKDB_C_API duckdb_state duckdb_file_handle_seek(duckdb_file_handle file_handle, int64_t position);
  // function file_handle_seek(file_handle: FileHandle, position: number): void
  Napi::Value file_handle_seek(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    // Positions come back from tell and size as numbers, so accept only those a
    // number holds exactly. duckdb rejects a negative one without setting an error.
    auto position = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "position");
    if (duckdb_file_handle_seek(file_handle, static_cast<int64_t>(position))) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to seek in file");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_file_handle_sync(duckdb_file_handle file_handle);
  // function file_handle_sync_sync(file_handle: FileHandle): void
  Napi::Value file_handle_sync_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle = GetFileHandleFromExternal(env, info[0]);
    if (duckdb_file_handle_sync(file_handle)) {
      ThrowErrorData(env, duckdb_file_handle_error_data(file_handle), "Failed to sync file");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_file_handle_close(duckdb_file_handle file_handle);
  // function file_handle_close_sync(file_handle: FileHandle): void
  Napi::Value file_handle_close_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto file_handle_holder_ptr = GetFileHandleHolderFromExternal(env, info[0]);
    auto file_handle = file_handle_holder_ptr->file_handle;
    // Closing again is a no-op.
    if (!file_handle) {
      return env.Undefined();
    }
    // The handle is destroyed whether or not the close succeeds, so read the
    // error first. It is not usable after a failed close either.
    duckdb_error_data error_data = nullptr;
    if (duckdb_file_handle_close(file_handle)) {
      error_data = duckdb_file_handle_error_data(file_handle);
    }
    DestroyFileHandleOfHolder(file_handle_holder_ptr);
    if (error_data) {
      ThrowErrorData(env, error_data, "Failed to close file");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_log_storage duckdb_create_log_storage(void);
  // function create_log_storage(): LogStorage
  Napi::Value create_log_storage(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    return CreateExternalForLogStorage(env, duckdb_create_log_storage());
  }

  // DUCKDB_C_API void duckdb_destroy_log_storage(duckdb_log_storage *log_storage);
  // function destroy_log_storage_sync(log_storage: LogStorage): void
  Napi::Value destroy_log_storage_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLogStorageHolderFromExternal(env, info[0]);
    duckdb_destroy_log_storage(&holder->log_storage);
    holder->internal_extra_data = nullptr;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_log_storage_set_write_log_entry(duckdb_log_storage log_storage, duckdb_logger_write_log_entry_t function);
  // function log_storage_set_write_log_entry(log_storage: LogStorage, func: WriteLogEntryFunction): void
  Napi::Value log_storage_set_write_log_entry(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLogStorageHolderFromExternal(env, info[0]);
    if (!holder->log_storage) {
      throw Napi::Error::New(env, "Invalid log storage argument");
    }
    auto callback = info[1].As<Napi::Function>();
    auto internal_extra_data = holder->EnsureInternalExtraData(ref_reaper);
    internal_extra_data->SetWriteLogEntry(env, callback);
    duckdb_log_storage_set_write_log_entry(holder->log_storage, LogStorageWriteLogEntry);
    holder->has_write_log_entry = true;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_log_storage_set_extra_data(duckdb_log_storage log_storage, void *extra_data, duckdb_delete_callback_t delete_callback);
  // function log_storage_set_extra_data(log_storage: LogStorage, extra_data?: object): void
  Napi::Value log_storage_set_extra_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLogStorageHolderFromExternal(env, info[0]);
    if (!holder->log_storage) {
      throw Napi::Error::New(env, "Invalid log storage argument");
    }
    auto internal_extra_data = holder->EnsureInternalExtraData(ref_reaper);
    internal_extra_data->SetUserExtraData(info[1]);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_log_storage_set_name(duckdb_log_storage log_storage, const char *name);
  // function log_storage_set_name(log_storage: LogStorage, name: string): void
  Napi::Value log_storage_set_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLogStorageHolderFromExternal(env, info[0]);
    if (!holder->log_storage) {
      throw Napi::Error::New(env, "Invalid log storage argument");
    }
    std::string name = info[1].As<Napi::String>();
    duckdb_log_storage_set_name(holder->log_storage, name.c_str());
    holder->has_name = !name.empty();
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_register_log_storage(duckdb_database database, duckdb_log_storage log_storage);
  // function register_log_storage(database: Database, log_storage: LogStorage): void
  Napi::Value register_log_storage(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto database = GetDatabaseFromExternal(env, info[0]);
    if (!database) {
      throw Napi::Error::New(env, "Invalid database argument");
    }
    auto holder = GetLogStorageHolderFromExternal(env, info[1]);
    if (holder->IsRegistered()) {
      throw Napi::Error::New(env, "Log storage has already been registered");
    }
    if (!holder->IsConfigured()) {
      throw Napi::Error::New(env, "Failed to register log storage");
    }
    holder->PrepareRegistration();
    if (duckdb_register_log_storage(database, holder->log_storage)) {
      throw Napi::Error::New(env, "Failed to register log storage");
    }
    holder->CompleteRegistration();
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_logical_type(duckdb_type type);
  // function create_logical_type(type: Type): LogicalType
  Napi::Value create_logical_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto type = static_cast<duckdb_type>(GetUInt32FromNumber(env, info[0].As<Napi::Number>(), "type"));
    auto logical_type = duckdb_create_logical_type(type);
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API char *duckdb_logical_type_get_alias(duckdb_logical_type type);
  // function logical_type_get_alias(logical_type: LogicalType): string | null
  Napi::Value logical_type_get_alias(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto alias = duckdb_logical_type_get_alias(logical_type);
    if (!alias) {
      return env.Null();
    }
    auto str = Napi::String::New(env, alias);
    duckdb_free(alias);
    return str;
  }

  // DUCKDB_C_API void duckdb_logical_type_set_alias(duckdb_logical_type type, const char *alias);
  // function logical_type_set_alias(logical_type: LogicalType, alias: string): void
  Napi::Value logical_type_set_alias(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    std::string alias = info[1].As<Napi::String>();
    duckdb_logical_type_set_alias(logical_type, alias.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_list_type(duckdb_logical_type type);
  // function create_list_type(logical_type: LogicalType): LogicalType
  Napi::Value create_list_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto child_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto list_logical_type = duckdb_create_list_type(child_logical_type);
    return CreateExternalForNonNullLogicalType(env, list_logical_type, "Failed to create LIST type");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_array_type(duckdb_logical_type type, idx_t array_size);
  // function create_array_type(logical_type: LogicalType, array_size: number): LogicalType
  Napi::Value create_array_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto child_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto array_size = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "array_size");
    auto array_logical_type = duckdb_create_array_type(child_logical_type, array_size);
    return CreateExternalForNonNullLogicalType(env, array_logical_type,
      "Failed to create ARRAY type of size " + std::to_string(array_size));
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_map_type(duckdb_logical_type key_type, duckdb_logical_type value_type);
  // function create_map_type(key_type: LogicalType, value_type: LogicalType): LogicalType
  Napi::Value create_map_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto key_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto value_logical_type = GetLogicalTypeFromExternal(env, info[1]);
    auto map_logical_type = duckdb_create_map_type(key_logical_type, value_logical_type);
    return CreateExternalForNonNullLogicalType(env, map_logical_type, "Failed to create MAP type");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_union_type(duckdb_logical_type *member_types, const char **member_names, idx_t member_count);
  // function create_union_type(member_types: readonly LogicalType[], member_names: readonly string[]): LogicalType
  Napi::Value create_union_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto member_types_array = info[0].As<Napi::Array>();
    auto member_names_array = info[1].As<Napi::Array>();
    auto member_types_count = member_types_array.Length();
    auto member_names_count = member_names_array.Length();
    auto member_count = member_types_count < member_names_count ? member_types_count : member_names_count;
    // If there are no members, we still need valid data pointers, so create single element vectors containing nulls.
    std::vector<duckdb_logical_type> member_types(member_count > 0 ? member_count : 1);
    std::vector<std::string> member_names_strings(member_count);
    std::vector<const char *> member_names(member_count > 0 ? member_count : 1);
    member_types[0] = nullptr;
    member_names[0] = nullptr;
    for (uint32_t i = 0; i < member_count; i++) {
      member_types[i] = GetLogicalTypeFromExternal(env, member_types_array.Get(i));
      member_names_strings[i] = member_names_array.Get(i).As<Napi::String>();
      member_names[i] = member_names_strings[i].c_str();
    }
    auto union_logical_type = duckdb_create_union_type(member_types.data(), member_names.data(), member_count);
    return CreateExternalForNonNullLogicalType(env, union_logical_type, "Failed to create UNION type");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_struct_type(duckdb_logical_type *member_types, const char **member_names, idx_t member_count);
  // function create_struct_type(member_types: readonly LogicalType[], member_names: readonly string[]): LogicalType
  Napi::Value create_struct_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto member_types_array = info[0].As<Napi::Array>();
    auto member_names_array = info[1].As<Napi::Array>();
    auto member_types_count = member_types_array.Length();
    auto member_names_count = member_names_array.Length();
    auto member_count = member_types_count < member_names_count ? member_types_count : member_names_count;
    // If there are no members, we still need valid data pointers, so create single element vectors containing nulls.
    std::vector<duckdb_logical_type> member_types(member_count > 0 ? member_count : 1);
    std::vector<std::string> member_names_strings(member_count);
    std::vector<const char *> member_names(member_count > 0 ? member_count : 1);
    member_types[0] = nullptr;
    member_names[0] = nullptr;
    for (uint32_t i = 0; i < member_count; i++) {
      member_types[i] = GetLogicalTypeFromExternal(env, member_types_array.Get(i));
      member_names_strings[i] = member_names_array.Get(i).As<Napi::String>();
      member_names[i] = member_names_strings[i].c_str();
    }
    auto struct_logical_type = duckdb_create_struct_type(member_types.data(), member_names.data(), member_count);
    return CreateExternalForNonNullLogicalType(env, struct_logical_type, "Failed to create STRUCT type");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_enum_type(const char **member_names, idx_t member_count);
  // function create_enum_type(member_names: readonly string[]): LogicalType
  Napi::Value create_enum_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto member_names_array = info[0].As<Napi::Array>();
    auto member_count = member_names_array.Length();
    std::vector<std::string> member_names_strings(member_count);
    // If there are no members, we still need a valid data pointer, so create a single element vector containing a null.
    std::vector<const char *> member_names(member_count > 0 ? member_count : 1);
    member_names[0] = nullptr;
    for (uint32_t i = 0; i < member_count; i++) {
      member_names_strings[i] = member_names_array.Get(i).As<Napi::String>();
      member_names[i] = member_names_strings[i].c_str();
    }
    auto enum_logical_type = duckdb_create_enum_type(member_names.data(), member_count);
    return CreateExternalForNonNullLogicalType(env, enum_logical_type,
      "Failed to create ENUM type. Its values may not be unique.");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_create_decimal_type(uint8_t width, uint8_t scale);
  // function create_decimal_type(width: number, scale: number): LogicalType
  Napi::Value create_decimal_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto width = GetUInt8FromNumber(env, info[0].As<Napi::Number>(), "width");
    auto scale = GetUInt8FromNumber(env, info[1].As<Napi::Number>(), "scale");
    auto decimal_logical_type = duckdb_create_decimal_type(width, scale);
    return CreateExternalForNonNullLogicalType(env, decimal_logical_type,
      "Failed to create DECIMAL(" + std::to_string(width) + "," + std::to_string(scale) + ") type");
  }

  // DUCKDB_C_API duckdb_type duckdb_get_type_id(duckdb_logical_type type);
  // function get_type_id(logical_type: LogicalType): Type
  Napi::Value get_type_id(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto type = duckdb_get_type_id(logical_type);
    return Napi::Number::New(env, type);
  }

  // DUCKDB_C_API uint8_t duckdb_decimal_width(duckdb_logical_type type);
  // function decimal_width(logical_type: LogicalType): number
  Napi::Value decimal_width(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto decimal_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto width = duckdb_decimal_width(decimal_logical_type);
    return Napi::Number::New(env, width);
  }

  // DUCKDB_C_API uint8_t duckdb_decimal_scale(duckdb_logical_type type);
  // function decimal_scale(logical_type: LogicalType): number
  Napi::Value decimal_scale(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto decimal_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto width = duckdb_decimal_scale(decimal_logical_type);
    return Napi::Number::New(env, width);
  }

  // DUCKDB_C_API duckdb_type duckdb_decimal_internal_type(duckdb_logical_type type);
  // function decimal_internal_type(logical_type: LogicalType): Type
  Napi::Value decimal_internal_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto decimal_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto type = duckdb_decimal_internal_type(decimal_logical_type);
    return Napi::Number::New(env, type);
  }

  // DUCKDB_C_API duckdb_type duckdb_enum_internal_type(duckdb_logical_type type);
  // function enum_internal_type(logical_type: LogicalType): Type
  Napi::Value enum_internal_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto enum_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto type = duckdb_enum_internal_type(enum_logical_type);
    return Napi::Number::New(env, type);
  }

  // DUCKDB_C_API uint32_t duckdb_enum_dictionary_size(duckdb_logical_type type);
  // function enum_dictionary_size(logical_type: LogicalType): number
  Napi::Value enum_dictionary_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto enum_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto size = duckdb_enum_dictionary_size(enum_logical_type);
    return Napi::Number::New(env, size);
  }

  // DUCKDB_C_API char *duckdb_enum_dictionary_value(duckdb_logical_type type, idx_t index);
  // function enum_dictionary_value(logical_type: LogicalType, index: number): string
  Napi::Value enum_dictionary_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto enum_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, duckdb_enum_dictionary_size(enum_logical_type), "enum value");
    auto value = duckdb_enum_dictionary_value(enum_logical_type, index);
    auto str = Napi::String::New(env, value);
    duckdb_free(value);
    return str;
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_list_type_child_type(duckdb_logical_type type);
  // function list_type_child_type(logical_type: LogicalType): LogicalType
  Napi::Value list_type_child_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto list_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto child_logical_type = duckdb_list_type_child_type(list_logical_type);
    return CreateExternalForNonNullLogicalType(env, child_logical_type, "Type is not a LIST or MAP");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_array_type_child_type(duckdb_logical_type type);
  // function array_type_child_type(logical_type: LogicalType): LogicalType
  Napi::Value array_type_child_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto array_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto child_logical_type = duckdb_array_type_child_type(array_logical_type);
    return CreateExternalForNonNullLogicalType(env, child_logical_type, "Type is not an ARRAY");
  }

  // DUCKDB_C_API idx_t duckdb_array_type_array_size(duckdb_logical_type type);
  // function array_type_array_size(logical_type: LogicalType): number
  Napi::Value array_type_array_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto array_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto array_size = duckdb_array_type_array_size(array_logical_type);
    return Napi::Number::New(env, array_size);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_map_type_key_type(duckdb_logical_type type);
  // function map_type_key_type(logical_type: LogicalType): LogicalType
  Napi::Value map_type_key_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto map_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto key_logical_type = duckdb_map_type_key_type(map_logical_type);
    return CreateExternalForNonNullLogicalType(env, key_logical_type, "Type is not a MAP");
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_map_type_value_type(duckdb_logical_type type);
  // function map_type_value_type(logical_type: LogicalType): LogicalType
  Napi::Value map_type_value_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto map_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto value_logical_type = duckdb_map_type_value_type(map_logical_type);
    return CreateExternalForNonNullLogicalType(env, value_logical_type, "Type is not a MAP");
  }

  // DUCKDB_C_API idx_t duckdb_struct_type_child_count(duckdb_logical_type type);
  // function struct_type_child_count(logical_type: LogicalType): number
  Napi::Value struct_type_child_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto struct_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto child_count = duckdb_struct_type_child_count(struct_logical_type);
    return Napi::Number::New(env, child_count);
  }

  // DUCKDB_C_API char *duckdb_struct_type_child_name(duckdb_logical_type type, idx_t index);
  // function struct_type_child_name(logical_type: LogicalType, index: number): string
  Napi::Value struct_type_child_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto struct_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, duckdb_struct_type_child_count(struct_logical_type), "struct entry");
    auto child_name = duckdb_struct_type_child_name(struct_logical_type, index);
    auto str = Napi::String::New(env, child_name);
    duckdb_free(child_name);
    return str;
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_struct_type_child_type(duckdb_logical_type type, idx_t index);
  // function struct_type_child_type(logical_type: LogicalType, index: number): LogicalType
  Napi::Value struct_type_child_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto struct_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, duckdb_struct_type_child_count(struct_logical_type), "struct entry");
    auto child_logical_type = duckdb_struct_type_child_type(struct_logical_type, index);
    return CreateExternalForLogicalType(env, child_logical_type);
  }

  // DUCKDB_C_API idx_t duckdb_union_type_member_count(duckdb_logical_type type);
  // function union_type_member_count(logical_type: LogicalType): number
  Napi::Value union_type_member_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto union_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto member_count = duckdb_union_type_member_count(union_logical_type);
    return Napi::Number::New(env, member_count);
  }

  // DUCKDB_C_API char *duckdb_union_type_member_name(duckdb_logical_type type, idx_t index);
  // function union_type_member_name(logical_type: LogicalType, index: number): string
  Napi::Value union_type_member_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto union_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, duckdb_union_type_member_count(union_logical_type), "union member");
    auto member_name = duckdb_union_type_member_name(union_logical_type, index);
    auto str = Napi::String::New(env, member_name);
    duckdb_free(member_name);
    return str;
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_union_type_member_type(duckdb_logical_type type, idx_t index);
  // function union_type_member_type(logical_type: LogicalType, index: number): LogicalType
  Napi::Value union_type_member_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto union_logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, duckdb_union_type_member_count(union_logical_type), "union member");
    auto member_logical_type = duckdb_union_type_member_type(union_logical_type, index);
    return CreateExternalForLogicalType(env, member_logical_type);
  }

  // DUCKDB_C_API void duckdb_destroy_logical_type(duckdb_logical_type *type);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_state duckdb_register_logical_type(duckdb_connection con, duckdb_logical_type type, duckdb_create_type_info info);
  // TODO register logical type
  // function register_logical_type(connection: Connection, logical_type: LogicalType, info: CreateTypeInfo): void

  // DUCKDB_C_API char *duckdb_geometry_type_get_crs(duckdb_logical_type type);
  // function geometry_type_get_crs(logical_type: LogicalType): string | null
  Napi::Value geometry_type_get_crs(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto crs = duckdb_geometry_type_get_crs(logical_type);
    if (!crs) {
      return env.Null();
    }
    auto str = Napi::String::New(env, crs);
    duckdb_free(crs);
    return str;
  }

  // DUCKDB_C_API duckdb_state duckdb_pending_prepared(duckdb_prepared_statement prepared_statement, duckdb_pending_result *out_result);
  // function pending_prepared(prepared_statement: PreparedStatement): PendingResult
  Napi::Value pending_prepared(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLivePreparedStatementHolderFromExternal(env, info[0]);
    duckdb_pending_result pending_result = nullptr;
    // This can bind the statement again.
    DuckDBConnectionScope connection_scope(ConnectionInFlight(holder->connection_holder).Interrupter());
    if (duckdb_pending_prepared(holder->prepared, &pending_result)) {
      std::string error = duckdb_pending_error(pending_result);
      duckdb_destroy_pending(&pending_result);
      throw Napi::Error::New(env, error);
    }
    return CreateExternalForPendingResult(env, pending_result, holder->connection_holder);
  }

  // DUCKDB_C_API void duckdb_destroy_pending(duckdb_pending_result *pending_result);
  // function destroy_pending_sync(pending_result: PendingResult): void
  Napi::Value destroy_pending_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pending_result_holder_ptr = GetPendingResultHolderFromExternal(env, info[0]);
    // A no-op if already destroyed. Deferred while execute_pending is in flight.
    RequestPendingResultDestroy(pending_result_holder_ptr);
    return env.Undefined();
  }

  // DUCKDB_C_API const char *duckdb_pending_error(duckdb_pending_result pending_result);
  // function pending_error(pending_result: PendingResult): string
  Napi::Value pending_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pending_result = GetPendingResultFromExternal(env, info[0]);
    auto error = duckdb_pending_error(pending_result);
    return Napi::String::New(env, error ? error : "");
  }

  // DUCKDB_C_API duckdb_pending_state duckdb_pending_execute_task(duckdb_pending_result pending_result);
  // function pending_execute_task(pending_result: PendingResult): PendingState
  Napi::Value pending_execute_task(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pending_result = GetPendingResultFromExternal(env, info[0]);
    auto pending_state = duckdb_pending_execute_task(pending_result);
    return Napi::Number::New(env, pending_state);
  }

  // DUCKDB_C_API duckdb_pending_state duckdb_pending_execute_check_state(duckdb_pending_result pending_result);
  // function pending_execute_check_state(pending_resulit: PendingResult): PendingState
  Napi::Value pending_execute_check_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pending_result = GetPendingResultFromExternal(env, info[0]);
    auto pending_state = duckdb_pending_execute_check_state(pending_result);
    return Napi::Number::New(env, pending_state);
  }

  // DUCKDB_C_API duckdb_state duckdb_execute_pending(duckdb_pending_result pending_result, duckdb_result *out_result);
  // function execute_pending(pending_result: PendingResult): Promise<Result>
  Napi::Value execute_pending(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pendingResultValue = info[0];
    auto worker = new ExecutePendingWorker(env, pendingResultValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API bool duckdb_pending_execution_is_finished(duckdb_pending_state pending_state);
  // function pending_execution_is_finished(pending_state: PendingState): boolean
  Napi::Value pending_execution_is_finished(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto pending_state = static_cast<duckdb_pending_state>(GetUInt32FromNumber(env, info[0].As<Napi::Number>(), "pending_state"));
    auto is_finished = duckdb_pending_execution_is_finished(pending_state);
    return Napi::Boolean::New(env, is_finished);
  }

  // DUCKDB_C_API duckdb_state duckdb_prepare(duckdb_connection connection, const char *query, duckdb_prepared_statement *out_prepared_statement);
  // function prepare(connection: Connection, query: string): Promise<PreparedStatement>
  Napi::Value prepare(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connectionValue = info[0];
    std::string query = info[1].As<Napi::String>();
    auto worker = new PrepareWorker(env, connectionValue, query);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API void duckdb_destroy_prepare(duckdb_prepared_statement *prepared_statement);
  // function destroy_prepare_sync(prepared_statement: PreparedStatement): void
  Napi::Value destroy_prepare_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement_holder_ptr = GetPreparedStatementHolderFromExternal(env, info[0]);
    // A no-op if already destroyed. Deferred while execute_prepared is in flight.
    RequestPreparedStatementDestroy(prepared_statement_holder_ptr);
    return env.Undefined();
  }

  // DUCKDB_C_API const char *duckdb_prepare_error(duckdb_prepared_statement prepared_statement);
  // not exposed: prepare rejects promise with error

  // DUCKDB_C_API idx_t duckdb_nparams(duckdb_prepared_statement prepared_statement);
  // function nparams(prepared_statement: PreparedStatement): number
  Napi::Value nparams(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto nparams = duckdb_nparams(prepared_statement);
    return Napi::Number::New(env, nparams);
  }

  // DUCKDB_C_API const char *duckdb_parameter_name(duckdb_prepared_statement prepared_statement, idx_t index);
  // function parameter_name(prepared_statement: PreparedStatement, index: number): string
  Napi::Value parameter_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto parameter_name = duckdb_parameter_name(prepared_statement, index);
    // duckdb.h: null means the index is out of range. Without this, the null
    // reaches Napi::String::New and surfaces as "Error in native callback".
    if (!parameter_name) {
      ThrowIndexOutOfRange(env, index, duckdb_nparams(prepared_statement), "parameter");
    }
    auto str = Napi::String::New(env, parameter_name);
    duckdb_free((void *)parameter_name);
    return str;
  }

  // DUCKDB_C_API duckdb_type duckdb_param_type(duckdb_prepared_statement prepared_statement, idx_t param_idx);
  // function param_type(prepared_statement: PreparedStatement, index: number): Type
  Napi::Value param_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    // Checked before the call rather than from the return value: duckdb.h says
    // INVALID means out of range, but it is also what a parameter in range
    // reports before it is bound, so it cannot tell the two apart.
    CheckOneBasedIndexInRange(env, index, duckdb_nparams(prepared_statement), "parameter");
    auto type = duckdb_param_type(prepared_statement, index);
    return Napi::Number::New(env, type);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_param_logical_type(duckdb_prepared_statement prepared_statement, idx_t param_idx);
  // function param_logical_type(prepared_statement: PreparedStatement, index: number): LogicalType
  Napi::Value param_logical_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto logical_type = duckdb_param_logical_type(prepared_statement, index);
    if (!logical_type) {
      throw Napi::Error::New(env, "Failed to get param logical type");
    }
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API duckdb_state duckdb_clear_bindings(duckdb_prepared_statement prepared_statement);
  // function clear_bindings(prepared_statement: PreparedStatement): void
  Napi::Value clear_bindings(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    if (duckdb_clear_bindings(prepared_statement)) {
      throw Napi::Error::New(env, "Failed to clear bindings");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_statement_type duckdb_prepared_statement_type(duckdb_prepared_statement statement);
  // function prepared_statement_type(prepared_statement: PreparedStatement): StatementType
  Napi::Value prepared_statement_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto statement_type = duckdb_prepared_statement_type(prepared_statement);
    return Napi::Number::New(env, statement_type);
  }

  // DUCKDB_C_API idx_t duckdb_prepared_statement_column_count(duckdb_prepared_statement prepared_statement);
  // function prepared_statement_column_count(prepared_statement: PreparedStatement): number
  Napi::Value prepared_statement_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto column_count = duckdb_prepared_statement_column_count(prepared_statement);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API const char *duckdb_prepared_statement_column_name(duckdb_prepared_statement prepared_statement, idx_t col_idx);
  // function prepared_statement_column_name(prepared_statement: PreparedStatement, index: number): string
  Napi::Value prepared_statement_column_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto column_name = duckdb_prepared_statement_column_name(prepared_statement, index);
    if (!column_name) {
      throw Napi::Error::New(env, "Failed to get prepared statement column name");
    }
    auto column_name_str = Napi::String::New(env, column_name);
    duckdb_free((void *)column_name);
    return column_name_str;
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_prepared_statement_column_logical_type(duckdb_prepared_statement prepared_statement, idx_t col_idx);
  // function prepared_statement_column_logical_type(prepared_statement: PreparedStatement, index: number): LogicalType
  Napi::Value prepared_statement_column_logical_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto logical_type = duckdb_prepared_statement_column_logical_type(prepared_statement, index);
    if (!logical_type) {
      throw Napi::Error::New(env, "Failed to get prepared statement column logical type");
    }
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API duckdb_type duckdb_prepared_statement_column_type(duckdb_prepared_statement prepared_statement, idx_t col_idx);
  // function prepared_statement_column_type(prepared_statement: PreparedStatement, index: number): Type
  Napi::Value prepared_statement_column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    // Checked before the call rather than from the return value: duckdb.h says
    // INVALID means out of range, but it also comes back for a column in range
    // whose type is still ambiguous, so it cannot tell the two apart.
    CheckIndexInRange(env, index,
      duckdb_prepared_statement_column_count(prepared_statement), "column");
    auto type = duckdb_prepared_statement_column_type(prepared_statement, index);
    return Napi::Number::New(env, type);
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_value(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_value val);
  // function bind_value(prepared_statement: PreparedStatement, index: number, value: Value): void
  Napi::Value bind_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetValueFromExternal(env, info[2]);
    if (duckdb_bind_value(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "value");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_parameter_index(duckdb_prepared_statement prepared_statement, idx_t *param_idx_out, const char *name);
  // function bind_parameter_index(prepared_statement: PreparedStatement, name: string): number
  Napi::Value bind_parameter_index(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    idx_t param_index;
    if (duckdb_bind_parameter_index(prepared_statement, &param_index, name.c_str())) {
      throw Napi::Error::New(env, "Failed to retrieve bind parameter index: no parameter named \"" + name + "\"");
    }
    return Napi::Number::New(env, param_index);
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_boolean(duckdb_prepared_statement prepared_statement, idx_t param_idx, bool val);
  // function bind_boolean(prepared_statement: PreparedStatement, index: number, bool: boolean): void
  Napi::Value bind_boolean(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = info[2].As<Napi::Boolean>();
    if (duckdb_bind_boolean(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "boolean");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_int8(duckdb_prepared_statement prepared_statement, idx_t param_idx, int8_t val);
  // function bind_int8(prepared_statement: PreparedStatement, index: number, int8: number): void
  Napi::Value bind_int8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetInt8FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_int8(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "int8");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_int16(duckdb_prepared_statement prepared_statement, idx_t param_idx, int16_t val);
  // function bind_int16(prepared_statement: PreparedStatement, index: number, int16: number): void
  Napi::Value bind_int16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetInt16FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_int16(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "int16");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_int32(duckdb_prepared_statement prepared_statement, idx_t param_idx, int32_t val);
  // function bind_int32(prepared_statement: PreparedStatement, index: number, int32: number): void
  Napi::Value bind_int32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetInt32FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_int32(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "int32");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_int64(duckdb_prepared_statement prepared_statement, idx_t param_idx, int64_t val);
  // function bind_int64(prepared_statement: PreparedStatement, index: number, int64: bigint): void
  Napi::Value bind_int64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    bool lossless;
    auto value = info[2].As<Napi::BigInt>().Int64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of int64 range");
    }
    if (duckdb_bind_int64(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "int64");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_hugeint(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_hugeint val);
  // function bind_hugeint(prepared_statement: PreparedStatement, index: number, hugeint: bigint): void
  Napi::Value bind_hugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetHugeIntFromBigInt(env, info[2].As<Napi::BigInt>());
    if (duckdb_bind_hugeint(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "hugeint");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_uhugeint(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_uhugeint val);
  // function bind_uhugeint(prepared_statement: PreparedStatement, index: number, uhugeint: bigint): void
  Napi::Value bind_uhugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetUHugeIntFromBigInt(env, info[2].As<Napi::BigInt>());
    if (duckdb_bind_uhugeint(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "uhugeint");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_decimal(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_decimal val);
  // function bind_decimal(prepared_statement: PreparedStatement, index: number, decimal: Decimal): void
  Napi::Value bind_decimal(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetDecimalFromObject(env, info[2].As<Napi::Object>());
    CheckDecimalInRange(env, value);
    if (duckdb_bind_decimal(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "decimal");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_uint8(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint8_t val);
  // function bind_uint8(prepared_statement: PreparedStatement, index: number, uint8: number): void
  Napi::Value bind_uint8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetUInt8FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_uint8(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "uint8");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_uint16(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint16_t val);
  // function bind_uint16(prepared_statement: PreparedStatement, index: number, uint16: number): void
  Napi::Value bind_uint16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetUInt16FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_uint16(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "uint16");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_uint32(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint32_t val);
  // function bind_uint32(prepared_statement: PreparedStatement, index: number, uint32: number): void
  Napi::Value bind_uint32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetUInt32FromNumber(env, info[2].As<Napi::Number>());
    if (duckdb_bind_uint32(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "uint32");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_uint64(duckdb_prepared_statement prepared_statement, idx_t param_idx, uint64_t val);
  // function bind_uint64(prepared_statement: PreparedStatement, index: number, uint64: bigint): void
  Napi::Value bind_uint64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    bool lossless;
    auto value = info[2].As<Napi::BigInt>().Uint64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of uint64 range");
    }
    if (duckdb_bind_uint64(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "uint64");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_float(duckdb_prepared_statement prepared_statement, idx_t param_idx, float val);
  // function bind_float(prepared_statement: PreparedStatement, index: number, float: number): void
  Napi::Value bind_float(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = info[2].As<Napi::Number>().FloatValue();
    if (duckdb_bind_float(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "float");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_double(duckdb_prepared_statement prepared_statement, idx_t param_idx, double val);
  // function bind_double(prepared_statement: PreparedStatement, index: number, double: number): void
  Napi::Value bind_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = info[2].As<Napi::Number>().DoubleValue();
    if (duckdb_bind_double(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "double");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_date(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_date val);
  // function bind_date(prepared_statement: PreparedStatement, index: number, date: Date_): void
  Napi::Value bind_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetDateFromObject(env, info[2].As<Napi::Object>());
    if (duckdb_bind_date(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "date");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_time(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_time val);
  // function bind_time(prepared_statement: PreparedStatement, index: number, time: Time): void
  Napi::Value bind_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetTimeFromObject(env, info[2].As<Napi::Object>());
    if (duckdb_bind_time(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "time");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_timestamp(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_timestamp val);
  // function bind_timestamp(prepared_statement: PreparedStatement, index: number, timestamp: Timestamp): void
  Napi::Value bind_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetTimestampFromObject(env, info[2].As<Napi::Object>());
    if (duckdb_bind_timestamp(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "timestamp");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_timestamp_tz(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_timestamp val);
  // function bind_timestamp_tz(prepared_statement: PreparedStatement, index: number, timestamp: Timestamp): void
  Napi::Value bind_timestamp_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetTimestampFromObject(env, info[2].As<Napi::Object>());
    if (duckdb_bind_timestamp_tz(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "timestamp_tz");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_interval(duckdb_prepared_statement prepared_statement, idx_t param_idx, duckdb_interval val);
  // function bind_interval(prepared_statement: PreparedStatement, index: number, interval: Interval): void
  Napi::Value bind_interval(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = GetIntervalFromObject(env, info[2].As<Napi::Object>());
    if (duckdb_bind_interval(prepared_statement, index, value)) {
      ThrowBindError(env, prepared_statement, "interval");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_varchar(duckdb_prepared_statement prepared_statement, idx_t param_idx, const char *val);
  // function bind_varchar(prepared_statement: PreparedStatement, index: number, varchar: string): void
  Napi::Value bind_varchar(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    std::string value = info[2].As<Napi::String>();
    if (duckdb_bind_varchar_length(prepared_statement, index, value.c_str(), value.size())) {
      ThrowBindError(env, prepared_statement, "varchar");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_varchar_length(duckdb_prepared_statement prepared_statement, idx_t param_idx, const char *val, idx_t length);
  // not exposed: JS string includes length

  // DUCKDB_C_API duckdb_state duckdb_bind_blob(duckdb_prepared_statement prepared_statement, idx_t param_idx, const void *data, idx_t length);
  // function bind_blob(prepared_statement: PreparedStatement, index: number, data: Uint8Array): void
  Napi::Value bind_blob(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto array = info[2].As<Napi::Uint8Array>();
    auto data = reinterpret_cast<void*>(array.Data());
    auto length = array.ByteLength();
    if (duckdb_bind_blob(prepared_statement, index, data, length)) {
      ThrowBindError(env, prepared_statement, "blob");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_bind_null(duckdb_prepared_statement prepared_statement, idx_t param_idx);
  // function bind_null(prepared_statement: PreparedStatement, index: number): void
  Napi::Value bind_null(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto prepared_statement = GetPreparedStatementToBindFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    if (duckdb_bind_null(prepared_statement, index)) {
      ThrowBindError(env, prepared_statement, "null");
    }
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_execute_prepared(duckdb_prepared_statement prepared_statement, duckdb_result *out_result);
  // function execute_prepared(prepared_statement: PreparedStatement): Promise<Result>
  Napi::Value execute_prepared(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto preparedStatementValue = info[0];
    auto worker = new ExecutePreparedWorker(env, preparedStatementValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API idx_t duckdb_extract_statements(duckdb_connection connection, const char *query, duckdb_extracted_statements *out_extracted_statements);
  // function extract_statements(connection: Connection, query: string): Promise<ExtractedStatementsAndCount>
  Napi::Value extract_statements(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connectionValue = info[0];
    std::string query = info[1].As<Napi::String>();
    auto worker = new ExtractStatementsWorker(env, connectionValue, query);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API duckdb_state duckdb_prepare_extracted_statement(duckdb_connection connection, duckdb_extracted_statements extracted_statements, idx_t index, duckdb_prepared_statement *out_prepared_statement);
  // function prepare_extracted_statement(connection: Connection, extracted_statements: ExtractedStatements, index: number): Promise<PreparedStatement>
  Napi::Value prepare_extracted_statement(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connectionValue = info[0];
    auto extractedStatementsValue = info[1];
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[2].As<Napi::Number>(), "index");
    auto worker = new PrepareExtractedStatementWorker(env, connectionValue, extractedStatementsValue, index);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API const char *duckdb_extract_statements_error(duckdb_extracted_statements extracted_statements);
  // function extract_statements_error(extracted_statements: ExtractedStatements): string
  Napi::Value extract_statements_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto extracted_statements = GetExtractedStatementsFromExternal(env, info[0]);
    auto error = duckdb_extract_statements_error(extracted_statements);
    return Napi::String::New(env, error ? error : "");
  }

  // DUCKDB_C_API void duckdb_destroy_extracted(duckdb_extracted_statements *extracted_statements);
  // not exposed: destroyed in finalizer

  // #ifndef DUCKDB_API_NO_DEPRECATED

  // DUCKDB_C_API duckdb_state duckdb_execute_prepared_streaming(duckdb_prepared_statement prepared_statement, duckdb_result *out_result);
  // function execute_prepared_streaming(prepared_statement: PreparedStatement): Promise<Result>
  Napi::Value execute_prepared_streaming(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto preparedStatementValue = info[0];
    auto worker = new ExecutePreparedStreamingWorker(env, preparedStatementValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API duckdb_state duckdb_pending_prepared_streaming(duckdb_prepared_statement prepared_statement, duckdb_pending_result *out_result);
  // function pending_prepared_streaming(prepared_statement: PreparedStatement): PendingResult
  Napi::Value pending_prepared_streaming(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLivePreparedStatementHolderFromExternal(env, info[0]);
    duckdb_pending_result pending_result = nullptr;
    // This can bind the statement again.
    DuckDBConnectionScope connection_scope(ConnectionInFlight(holder->connection_holder).Interrupter());
    if (duckdb_pending_prepared_streaming(holder->prepared, &pending_result)) {
      std::string error = duckdb_pending_error(pending_result);
      duckdb_destroy_pending(&pending_result);
      throw Napi::Error::New(env, error);
    }
    return CreateExternalForPendingResult(env, pending_result, holder->connection_holder);
  }

  // #endif

  // DUCKDB_C_API duckdb_state duckdb_query(duckdb_connection connection, const char *query, duckdb_result *out_result);
  // function query(connection: Connection, query: string): Promise<Result>
  Napi::Value query(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto connectionValue = info[0];
    std::string query = info[1].As<Napi::String>();
    auto worker = new QueryWorker(env, connectionValue, query);
    worker->Queue();
    return worker->Promise();
  }


  // DUCKDB_C_API void duckdb_destroy_result(duckdb_result *result);
  // function destroy_result_sync(result: Result): void
  Napi::Value destroy_result_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_holder_ptr = GetResultHolderFromExternal(env, info[0]);
    // A no-op if already destroyed. Deferred while fetch_chunk is in flight.
    RequestResultDestroy(result_holder_ptr);
    return env.Undefined();
  }

  // DUCKDB_C_API const char *duckdb_column_name(duckdb_result *result, idx_t col);
  // function column_name(result: Result, column_index: number): string
  Napi::Value column_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto column_name = duckdb_column_name(result_ptr, column_index);
    if (!column_name) {
      ThrowIndexOutOfRange(env, column_index, duckdb_column_count(result_ptr), "column");
    }
    return Napi::String::New(env, column_name);
  }

  // DUCKDB_C_API duckdb_type duckdb_column_type(duckdb_result *result, idx_t col);
  // function column_type(result: Result, column_index: number): Type
  Napi::Value column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto column_type = duckdb_column_type(result_ptr, column_index);
    // duckdb.h: INVALID means the column is out of range. A column of a
    // successful result never has it otherwise.
    if (column_type == DUCKDB_TYPE_INVALID) {
      ThrowIndexOutOfRange(env, column_index, duckdb_column_count(result_ptr), "column");
    }
    return Napi::Number::New(env, column_type);
  }

  // DUCKDB_C_API duckdb_statement_type duckdb_result_statement_type(duckdb_result result);
  // function result_statement_type(result: Result): StatementType
  Napi::Value result_statement_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto statement_type = duckdb_result_statement_type(*result_ptr);
    return Napi::Number::New(env, statement_type);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_column_logical_type(duckdb_result *result, idx_t col);
  // function column_logical_type(result: Result, column_index: number): LogicalType
  Napi::Value column_logical_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto column_logical_type = duckdb_column_logical_type(result_ptr, column_index);
    if (!column_logical_type) {
      ThrowIndexOutOfRange(env, column_index, duckdb_column_count(result_ptr), "column");
    }
    return CreateExternalForLogicalType(env, column_logical_type);
  }

  // DUCKDB_C_API duckdb_arrow_options duckdb_result_get_arrow_options(duckdb_result *result);
  // TODO arrow

  // DUCKDB_C_API idx_t duckdb_column_count(duckdb_result *result);
  // function column_count(result: Result): number
  Napi::Value column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto column_count = duckdb_column_count(result_ptr);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API idx_t duckdb_rows_changed(duckdb_result *result);
  // function rows_changed(result: Result): number
  Napi::Value rows_changed(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto rows_changed = duckdb_rows_changed(result_ptr);
    return Napi::Number::New(env, rows_changed);
  }

  // DUCKDB_C_API const char *duckdb_result_error(duckdb_result *result);
  // not exposed: query, execute_prepared, and execute_pending reject promise with error

  // DUCKDB_C_API duckdb_error_type duckdb_result_error_type(duckdb_result *result);
  // not exposed: query, execute_prepared, and execute_pending reject promise with error

  // DUCKDB_C_API duckdb_result_type duckdb_result_return_type(duckdb_result result);
  // function result_return_type(result: Result): ResultType
  Napi::Value result_return_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto result_type = duckdb_result_return_type(*result_ptr);
    return Napi::Number::New(env, result_type);
  }

  // DUCKDB_C_API duckdb_data_chunk duckdb_fetch_chunk(duckdb_result result);
  // function fetch_chunk(result: Result): Promise<DataChunk | null>
  Napi::Value fetch_chunk(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto resultValue = info[0];
    auto worker = new FetchWorker(env, resultValue);
    worker->Queue();
    return worker->Promise();
  }

  // DUCKDB_C_API duckdb_error_data duckdb_create_error_data(duckdb_error_type type, const char *message);
  // TODO error data

  // DUCKDB_C_API void duckdb_destroy_error_data(duckdb_error_data *error_data);
  // TODO error data

  // DUCKDB_C_API duckdb_error_type duckdb_error_data_error_type(duckdb_error_data error_data);
  // TODO error data

  // DUCKDB_C_API const char *duckdb_error_data_message(duckdb_error_data error_data);
  // TODO error data

  // DUCKDB_C_API bool duckdb_error_data_has_error(duckdb_error_data error_data);
  // TODO error data

  // DUCKDB_C_API void *duckdb_malloc(size_t size);
  // not exposed: only used internally

  // DUCKDB_C_API void duckdb_free(void *ptr);
  // not exposed: only used internally

  // DUCKDB_C_API idx_t duckdb_vector_size(void);
  // function vector_size(): number
  Napi::Value vector_size(const Napi::CallbackInfo& info) {
    return Napi::Number::New(info.Env(), duckdb_vector_size());
  }

  // DUCKDB_C_API bool duckdb_string_is_inlined(duckdb_string_t string);
  // not exposed: handled internally

  // DUCKDB_C_API uint32_t duckdb_string_t_length(duckdb_string_t string);
  // not exposed: handled internally

  // DUCKDB_C_API const char *duckdb_string_t_data(duckdb_string_t *string);
  // not exposed: handled internally

  // DUCKDB_C_API duckdb_error_data duckdb_valid_utf8_check(const char *str, idx_t len);
  // TODO utf8

  // #ifndef DUCKDB_API_NO_DEPRECATED

  // DUCKDB_C_API idx_t duckdb_row_count(duckdb_result *result);
  // function row_count(result: Result): number
  Napi::Value row_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto row_count = duckdb_row_count(result_ptr);
    return Napi::Number::New(env, row_count);
  }

  // DUCKDB_C_API void *duckdb_column_data(duckdb_result *result, idx_t col);
  // deprecated

  // DUCKDB_C_API bool *duckdb_nullmask_data(duckdb_result *result, idx_t col);
  // deprecated

  // DUCKDB_C_API duckdb_data_chunk duckdb_result_get_chunk(duckdb_result result, idx_t chunk_index);
  // function result_get_chunk(result: Result, chunkIndex: number): DataChunk
  Napi::Value result_get_chunk(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto chunk_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "chunk_index");
    auto chunk = duckdb_result_get_chunk(*result_ptr, chunk_index);
    if (!chunk) {
      throw Napi::Error::New(env, "Failed to get data chunk. Only supported for materialized results.");
    }
    return CreateExternalForMaterializedDataChunk(env, chunk);
  }

  // DUCKDB_C_API bool duckdb_result_is_streaming(duckdb_result result);
  // function result_is_streaming(result: Result): boolean
  Napi::Value result_is_streaming(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto is_streaming = duckdb_result_is_streaming(*result_ptr);
    return Napi::Boolean::New(env, is_streaming);
  }

  // DUCKDB_C_API idx_t duckdb_result_chunk_count(duckdb_result result);
  // function result_chunk_count(result: Result): number
  Napi::Value result_chunk_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto result_ptr = GetResultFromExternal(env, info[0]);
    auto chunk_count = duckdb_result_chunk_count(*result_ptr);
    return Napi::Number::New(env, chunk_count);
  }

  // DUCKDB_C_API duckdb_data_chunk duckdb_stream_fetch_chunk(duckdb_result result);
  // deprecated

  // #endif

  // DUCKDB_C_API void duckdb_add_replacement_scan(duckdb_database db, duckdb_replacement_callback_t replacement, void *extra_data, duckdb_delete_callback_t delete_callback);
  // TODO replacement scan

  // DUCKDB_C_API void duckdb_replacement_scan_set_function_name(duckdb_replacement_scan_info info, const char *function_name);
  // TODO replacement scan

  // DUCKDB_C_API void duckdb_replacement_scan_add_parameter(duckdb_replacement_scan_info info, duckdb_value parameter);
  // TODO replacement scan

  // DUCKDB_C_API void duckdb_replacement_scan_set_error(duckdb_replacement_scan_info info, const char *error);
  // TODO replacement scan

  // DUCKDB_C_API duckdb_scalar_function duckdb_create_scalar_function(void);
  // function create_scalar_function(): ScalarFunction
  Napi::Value create_scalar_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = duckdb_create_scalar_function();
    return CreateExternalForScalarFunction(env, scalar_function);
  }

  // DUCKDB_C_API void duckdb_destroy_scalar_function(duckdb_scalar_function *scalar_function);
  // function destroy_scalar_function_sync(scalar_function: ScalarFunction): void
  Napi::Value destroy_scalar_function_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetScalarFunctionHolderFromExternal(env, info[0]);
    // duckdb_destroy_scalar_function is a no-op if already destroyed. It runs the
    // delete callback for the extra info, so the holder must forget it.
    duckdb_destroy_scalar_function(&holder->scalar_function);
    holder->internal_extra_info = nullptr;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_name(duckdb_scalar_function scalar_function, const char *name);
  // function scalar_function_set_name(scalar_function: ScalarFunction, name: string): void
  Napi::Value scalar_function_set_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    duckdb_scalar_function_set_name(scalar_function, name.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_varargs(duckdb_scalar_function scalar_function, duckdb_logical_type type);
  // function scalar_function_set_varargs(scalar_function: ScalarFunction, logical_type: LogicalType): void
  Napi::Value scalar_function_set_varargs(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    auto logical_type = GetLogicalTypeFromExternal(env, info[1]);
    duckdb_scalar_function_set_varargs(scalar_function, logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_special_handling(duckdb_scalar_function scalar_function);
  // function scalar_function_set_special_handling(scalar_function: ScalarFunction): void
  Napi::Value scalar_function_set_special_handling(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    duckdb_scalar_function_set_special_handling(scalar_function);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_volatile(duckdb_scalar_function scalar_function);
  // function scalar_function_set_volatile(scalar_function: ScalarFunction): void
  Napi::Value scalar_function_set_volatile(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    duckdb_scalar_function_set_volatile(scalar_function);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_add_parameter(duckdb_scalar_function scalar_function, duckdb_logical_type type);
  // function scalar_function_add_parameter(scalar_function: ScalarFunction, logical_type: LogicalType): void
  Napi::Value scalar_function_add_parameter(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    auto logical_type = GetLogicalTypeFromExternal(env, info[1]);
    duckdb_scalar_function_add_parameter(scalar_function, logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_return_type(duckdb_scalar_function scalar_function, duckdb_logical_type type);
  // function scalar_function_set_return_type(scalar_function: ScalarFunction, logical_type: LogicalType): void
  Napi::Value scalar_function_set_return_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto scalar_function = GetScalarFunctionFromExternal(env, info[0]);
    auto logical_type = GetLogicalTypeFromExternal(env, info[1]);
    duckdb_scalar_function_set_return_type(scalar_function, logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_extra_info(duckdb_scalar_function scalar_function, void *extra_info, duckdb_delete_callback_t destroy);
  // function scalar_function_set_extra_info(scalar_function: ScalarFunction, extra_info: object): void
  Napi::Value scalar_function_set_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveScalarFunctionHolderFromExternal(env, info[0]);
    auto user_extra_info = info[1].As<Napi::Object>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetUserExtraInfo(ref_reaper, user_extra_info);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_bind(duckdb_scalar_function scalar_function, duckdb_scalar_function_bind_t bind);
  // function scalar_function_set_bind(scalar_function: ScalarFunction, func: ScalarFunctionBindFunction): void
  Napi::Value scalar_function_set_bind(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveScalarFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetBindFunction(env, func);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_bind_data(duckdb_bind_info info, void *bind_data, duckdb_delete_callback_t destroy);
  // function scalar_function_set_bind_data(info: ScalarFunctionBindInfo, bind_data: object): void
  Napi::Value scalar_function_set_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_call = GetScalarFunctionBindCallFromExternal(env, info[0]);
    auto user_bind_data = info[1].As<Napi::Object>();
    bind_call.internal_bind_data->SetUserBindData(ref_reaper, user_bind_data);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_bind_data_copy(duckdb_bind_info info, duckdb_copy_callback_t copy);
  // not exposed: handled by ScalarFunctionBindFunction

  // DUCKDB_C_API void duckdb_scalar_function_bind_set_error(duckdb_bind_info info, const char *error);
  // function scalar_function_bind_set_error(bind_info: ScalarFunctionBindInfo, error: string): void
  Napi::Value scalar_function_bind_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetScalarFunctionBindInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_scalar_function_bind_set_error(bind_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_function(duckdb_scalar_function scalar_function, duckdb_scalar_function_t function);
  // function scalar_function_set_function(scalar_function: ScalarFunction, func: ScalarFunctionMainFunction): void
  Napi::Value scalar_function_set_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveScalarFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetMainFunction(env, func);
    duckdb_scalar_function_set_function(holder->scalar_function, &ScalarFunctionMainFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_register_scalar_function(duckdb_connection con, duckdb_scalar_function scalar_function);
  // function register_scalar_function(connection: Connection, scalar_function: ScalarFunction): void
  Napi::Value register_scalar_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    ref_reaper->ListenForExit();
    auto &connection_holder = GetConnectionHolderFromExternal(env, info[0]);
    auto holder = GetLiveScalarFunctionHolderFromExternal(env, info[1]);
    if (duckdb_register_scalar_function(GetConnectionOfHolder(*connection_holder), holder->scalar_function)) {
      throw Napi::Error::New(env, "Failed to register scalar function");
    }
    if (holder->internal_extra_info) {
      holder->internal_extra_info->database_record->Record(connection_holder->database_holder);
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_scalar_function_get_extra_info(duckdb_function_info info);
  // function scalar_function_get_extra_info(function_info: ScalarFunctionInfo): object | undefined
  Napi::Value scalar_function_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetScalarFunctionInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetScalarFunctionInternalExtraInfoFromFunctionInfo(function_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_scalar_function_bind_get_extra_info(duckdb_bind_info info);
  // function scalar_function_bind_get_extra_info(bind_info: ScalarFunctionBindInfo): object | undefined
  Napi::Value scalar_function_bind_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetScalarFunctionBindInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetScalarFunctionInternalExtraInfoFromBindInfo(bind_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_scalar_function_get_bind_data(duckdb_function_info info);
  // function scalar_function_get_bind_data(function_info: ScalarFunctionInfo): object | undefined
  Napi::Value scalar_function_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetScalarFunctionInfoFromExternal(env, info[0]);
    auto internal_bind_data = reinterpret_cast<ScalarFunctionInternalBindData*>(duckdb_scalar_function_get_bind_data(function_info));
    if (!internal_bind_data || !internal_bind_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_bind_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_scalar_function_get_client_context(duckdb_bind_info info, duckdb_client_context *out_context);
  // function scalar_function_get_client_context(bind_info: ScalarFunctionBindInfo): ClientContext
  Napi::Value scalar_function_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetScalarFunctionBindInfoFromExternal(env, info[0]);
    duckdb_client_context client_context = nullptr;
    duckdb_scalar_function_get_client_context(bind_info, &client_context);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetScalarFunctionInternalExtraInfoFromBindInfo(bind_info));
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_error(duckdb_function_info info, const char *error);
  // function scalar_function_set_error(function_info: ScalarFunctionInfo, error: string): void
  Napi::Value scalar_function_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetScalarFunctionInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_scalar_function_set_error(function_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_scalar_function_set duckdb_create_scalar_function_set(const char *name);
  // TODO scalar function set

  // DUCKDB_C_API void duckdb_destroy_scalar_function_set(duckdb_scalar_function_set *scalar_function_set);
  // TODO scalar function set

  // DUCKDB_C_API duckdb_state duckdb_add_scalar_function_to_set(duckdb_scalar_function_set set, duckdb_scalar_function function);
  // TODO scalar function set

  // DUCKDB_C_API duckdb_state duckdb_register_scalar_function_set(duckdb_connection con, duckdb_scalar_function_set set);
  // TODO scalar function set

  // DUCKDB_C_API idx_t duckdb_scalar_function_bind_get_argument_count(duckdb_bind_info info);
  // TODO scalar function expression

  // DUCKDB_C_API duckdb_expression duckdb_scalar_function_bind_get_argument(duckdb_bind_info info, idx_t index);
  // TODO scalar function expression

  // DUCKDB_C_API void *duckdb_scalar_function_get_state(duckdb_function_info info);
  // function scalar_function_get_state(function_info: ScalarFunctionInfo): object | undefined
  Napi::Value scalar_function_get_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetScalarFunctionInfoFromExternal(env, info[0]);
    auto internal_state = reinterpret_cast<ScalarFunctionInternalState*>(duckdb_scalar_function_get_state(function_info));
    if (!internal_state || !internal_state->user_state_ref) {
      return env.Undefined();
    }
    return internal_state->user_state_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_scalar_function_set_init(duckdb_scalar_function scalar_function, duckdb_scalar_function_init_t init);
  // function scalar_function_set_init(scalar_function: ScalarFunction, func: ScalarFunctionInitFunction): void
  Napi::Value scalar_function_set_init(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveScalarFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetInitFunction(env, func);
    duckdb_scalar_function_set_init(holder->scalar_function, &ScalarFunctionInitFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_init_set_error(duckdb_init_info info, const char *error);
  // function scalar_function_init_set_error(init_info: ScalarFunctionInitInfo, error: string): void
  Napi::Value scalar_function_init_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetScalarFunctionInitInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_scalar_function_init_set_error(init_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_init_set_state(duckdb_init_info info, void *state, duckdb_delete_callback_t destroy);
  // function scalar_function_init_set_state(init_info: ScalarFunctionInitInfo, state: object): void
  Napi::Value scalar_function_init_set_state(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetScalarFunctionInitInfoFromExternal(env, info[0]);
    auto user_state = info[1].As<Napi::Object>();
    auto internal_state = new ScalarFunctionInternalState();
    internal_state->SetUserState(ref_reaper, user_state);
    duckdb_scalar_function_init_set_state(init_info, internal_state, reinterpret_cast<duckdb_delete_callback_t>(DeleteScalarFunctionInternalState));
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_scalar_function_init_get_client_context(duckdb_init_info info, duckdb_client_context *out_context);
  // function scalar_function_init_get_client_context(init_info: ScalarFunctionInitInfo): ClientContext
  Napi::Value scalar_function_init_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetScalarFunctionInitInfoFromExternal(env, info[0]);
    duckdb_client_context client_context = nullptr;
    duckdb_scalar_function_init_get_client_context(init_info, &client_context);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetScalarFunctionInternalExtraInfoFromInitInfo(init_info));
  }

  // DUCKDB_C_API void *duckdb_scalar_function_init_get_bind_data(duckdb_init_info info);
  // function scalar_function_init_get_bind_data(init_info: ScalarFunctionInitInfo): object | undefined
  Napi::Value scalar_function_init_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetScalarFunctionInitInfoFromExternal(env, info[0]);
    auto internal_bind_data = reinterpret_cast<ScalarFunctionInternalBindData*>(duckdb_scalar_function_init_get_bind_data(init_info));
    if (!internal_bind_data || !internal_bind_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_bind_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_scalar_function_init_get_extra_info(duckdb_init_info info);
  // function scalar_function_init_get_extra_info(init_info: ScalarFunctionInitInfo): object | undefined
  Napi::Value scalar_function_init_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetScalarFunctionInitInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetScalarFunctionInternalExtraInfoFromInitInfo(init_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API duckdb_state duckdb_table_description_create(duckdb_connection connection, const char *schema, const char *table, duckdb_table_description *out);
  // TODO table description

  // DUCKDB_C_API duckdb_state duckdb_table_description_create_ext(duckdb_connection connection, const char *catalog, const char *schema, const char *table, duckdb_table_description *out);
  // TODO table description

  // DUCKDB_C_API void duckdb_table_description_destroy(duckdb_table_description *table_description);
  // TODO table description

  // DUCKDB_C_API const char *duckdb_table_description_error(duckdb_table_description table_description);
  // TODO table description

  // DUCKDB_C_API duckdb_state duckdb_column_has_default(duckdb_table_description table_description, idx_t index, bool *out);
  // TODO table description

  // DUCKDB_C_API idx_t duckdb_table_description_get_column_count(duckdb_table_description table_description);
  // TODO table description

  // DUCKDB_C_API char *duckdb_table_description_get_column_name(duckdb_table_description table_description, idx_t index);
  // TODO table description

  // DUCKDB_C_API duckdb_logical_type duckdb_table_description_get_column_type(duckdb_table_description table_description, idx_t index);
  // TODO table description

  // DUCKDB_C_API duckdb_table_function duckdb_create_table_function(void);
  // function create_table_function(): TableFunction
  Napi::Value create_table_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto table_function = duckdb_create_table_function();
    return CreateExternalForTableFunction(env, table_function);
  }

  // DUCKDB_C_API void duckdb_destroy_table_function(duckdb_table_function *table_function);
  // function destroy_table_function_sync(table_function: TableFunction): void
  Napi::Value destroy_table_function_sync(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetTableFunctionHolderFromExternal(env, info[0]);
    // duckdb_destroy_table_function is a no-op if already destroyed. It runs the
    // delete callback for the extra info, so the holder must forget it.
    duckdb_destroy_table_function(&holder->table_function);
    holder->internal_extra_info = nullptr;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_name(duckdb_table_function table_function, const char *name);
  // function table_function_set_name(table_function: TableFunction, name: string): void
  Napi::Value table_function_set_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto table_function = GetTableFunctionFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    duckdb_table_function_set_name(table_function, name.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_add_parameter(duckdb_table_function table_function, duckdb_logical_type type);
  // function table_function_add_parameter(table_function: TableFunction, logical_type: LogicalType): void
  Napi::Value table_function_add_parameter(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto table_function = GetTableFunctionFromExternal(env, info[0]);
    auto logical_type = GetLogicalTypeFromExternal(env, info[1]);
    duckdb_table_function_add_parameter(table_function, logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_add_named_parameter(duckdb_table_function table_function, const char *name, duckdb_logical_type type);
  // function table_function_add_named_parameter(table_function: TableFunction, name: string, logical_type: LogicalType): void
  Napi::Value table_function_add_named_parameter(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto table_function = GetTableFunctionFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    auto logical_type = GetLogicalTypeFromExternal(env, info[2]);
    duckdb_table_function_add_named_parameter(table_function, name.c_str(), logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_extra_info(duckdb_table_function table_function, void *extra_info, duckdb_delete_callback_t destroy);
  // function table_function_set_extra_info(table_function: TableFunction, extra_info: object): void
  Napi::Value table_function_set_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[0]);
    auto user_extra_info = info[1].As<Napi::Object>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetUserExtraInfo(ref_reaper, user_extra_info);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_bind(duckdb_table_function table_function, duckdb_table_function_bind_t bind);
  // function table_function_set_bind(table_function: TableFunction, func: TableFunctionBindFunction): void
  Napi::Value table_function_set_bind(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetBindFunction(env, func);
    duckdb_table_function_set_bind(holder->table_function, &TableFunctionBindFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_init(duckdb_table_function table_function, duckdb_table_function_init_t init);
  // function table_function_set_init(table_function: TableFunction, func: TableFunctionInitFunction): void
  Napi::Value table_function_set_init(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetInitFunction(env, func);
    duckdb_table_function_set_init(holder->table_function, &TableFunctionInitFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_local_init(duckdb_table_function table_function, duckdb_table_function_init_t init);
  // function table_function_set_local_init(table_function: TableFunction, func: TableFunctionInitFunction): void
  Napi::Value table_function_set_local_init(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetLocalInitFunction(env, func);
    duckdb_table_function_set_local_init(holder->table_function, &TableFunctionLocalInitFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_set_function(duckdb_table_function table_function, duckdb_table_function_t function);
  // function table_function_set_function(table_function: TableFunction, func: TableFunctionMainFunction): void
  Napi::Value table_function_set_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[0]);
    auto func = info[1].As<Napi::Function>();
    holder->EnsureInternalExtraInfo(ref_reaper);
    holder->internal_extra_info->SetMainFunction(env, func);
    duckdb_table_function_set_function(holder->table_function, &TableFunctionMainFunction);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_table_function_supports_projection_pushdown(duckdb_table_function table_function, bool pushdown);
  // function table_function_supports_projection_pushdown(table_function: TableFunction, pushdown: boolean): void
  Napi::Value table_function_supports_projection_pushdown(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto table_function = GetTableFunctionFromExternal(env, info[0]);
    auto pushdown = info[1].As<Napi::Boolean>().Value();
    duckdb_table_function_supports_projection_pushdown(table_function, pushdown);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_register_table_function(duckdb_connection con, duckdb_table_function function);
  // function register_table_function(connection: Connection, table_function: TableFunction): void
  Napi::Value register_table_function(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    ref_reaper->ListenForExit();
    auto &connection_holder = GetConnectionHolderFromExternal(env, info[0]);
    auto holder = GetLiveTableFunctionHolderFromExternal(env, info[1]);
    if (duckdb_register_table_function(GetConnectionOfHolder(*connection_holder), holder->table_function)) {
      throw Napi::Error::New(env, "Failed to register table function");
    }
    if (holder->internal_extra_info) {
      holder->internal_extra_info->database_record->Record(connection_holder->database_holder);
    }
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_bind_get_extra_info(duckdb_bind_info info);
  // function bind_get_extra_info(bind_info: TableFunctionBindInfo): object | undefined
  Napi::Value bind_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetTableFunctionInternalExtraInfoFromBindInfo(bind_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_table_function_get_client_context(duckdb_bind_info info, duckdb_client_context *out_context);
  // function table_function_get_client_context(bind_info: TableFunctionBindInfo): ClientContext
  Napi::Value table_function_get_client_context(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    duckdb_client_context client_context = nullptr;
    duckdb_table_function_get_client_context(bind_info, &client_context);
    if (!client_context) {
      throw Napi::Error::New(env, "Failed to get client context");
    }
    return CreateExternalForCallbackClientContext(env, client_context, GetTableFunctionInternalExtraInfoFromBindInfo(bind_info));
  }

  // DUCKDB_C_API void duckdb_bind_add_result_column(duckdb_bind_info info, const char *name, duckdb_logical_type type);
  // function bind_add_result_column(bind_info: TableFunctionBindInfo, name: string, logical_type: LogicalType): void
  Napi::Value bind_add_result_column(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    auto logical_type = GetLogicalTypeFromExternal(env, info[2]);
    duckdb_bind_add_result_column(bind_info, name.c_str(), logical_type);
    return env.Undefined();
  }

  // DUCKDB_C_API idx_t duckdb_bind_get_parameter_count(duckdb_bind_info info);
  // function bind_get_parameter_count(bind_info: TableFunctionBindInfo): number
  Napi::Value bind_get_parameter_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto parameter_count = duckdb_bind_get_parameter_count(bind_info);
    return Napi::Number::New(env, parameter_count);
  }

  // DUCKDB_C_API duckdb_value duckdb_bind_get_parameter(duckdb_bind_info info, idx_t index);
  // function bind_get_parameter(bind_info: TableFunctionBindInfo, index: number): Value
  Napi::Value bind_get_parameter(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto value = duckdb_bind_get_parameter(bind_info, index);
    if (!value) {
      throw Napi::Error::New(env, "Failed to get parameter");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_bind_get_named_parameter(duckdb_bind_info info, const char *name);
  // function bind_get_named_parameter(bind_info: TableFunctionBindInfo, name: string): Value | null
  Napi::Value bind_get_named_parameter(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    std::string name = info[1].As<Napi::String>();
    auto value = duckdb_bind_get_named_parameter(bind_info, name.c_str());
    if (!value) {
      // The C API returns null when no parameter with this name was supplied.
      return env.Null();
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API void duckdb_bind_set_bind_data(duckdb_bind_info info, void *bind_data, duckdb_delete_callback_t destroy);
  // function bind_set_bind_data(bind_info: TableFunctionBindInfo, bind_data: object): void
  Napi::Value bind_set_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto user_bind_data = info[1].As<Napi::Object>();
    auto internal_bind_data = new TableFunctionInternalBindData();
    internal_bind_data->SetUserBindData(ref_reaper, user_bind_data);
    duckdb_bind_set_bind_data(bind_info, internal_bind_data, reinterpret_cast<duckdb_delete_callback_t>(DeleteTableFunctionInternalBindData));
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_bind_set_cardinality(duckdb_bind_info info, idx_t cardinality, bool is_exact);
  // function bind_set_cardinality(bind_info: TableFunctionBindInfo, cardinality: number, is_exact: boolean): void
  Napi::Value bind_set_cardinality(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    // Unlike a chunk size or a column count, a cardinality estimate can exceed
    // what fits in 32 bits.
    auto cardinality = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "cardinality");
    auto is_exact = info[2].As<Napi::Boolean>().Value();
    duckdb_bind_set_cardinality(bind_info, cardinality, is_exact);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_bind_set_error(duckdb_bind_info info, const char *error);
  // function bind_set_error(bind_info: TableFunctionBindInfo, error: string): void
  Napi::Value bind_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_bind_set_error(bind_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_init_get_extra_info(duckdb_init_info info);
  // function init_get_extra_info(init_info: TableFunctionInitInfo): object | undefined
  Napi::Value init_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetTableFunctionInternalExtraInfoFromInitInfo(init_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_init_get_bind_data(duckdb_init_info info);
  // function init_get_bind_data(init_info: TableFunctionInitInfo): object | undefined
  Napi::Value init_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto internal_bind_data = reinterpret_cast<TableFunctionInternalBindData*>(duckdb_init_get_bind_data(init_info));
    if (!internal_bind_data || !internal_bind_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_bind_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_init_set_init_data(duckdb_init_info info, void *init_data, duckdb_delete_callback_t destroy);
  // function init_set_init_data(init_info: TableFunctionInitInfo, init_data: object): void
  Napi::Value init_set_init_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto user_init_data = info[1].As<Napi::Object>();
    auto internal_init_data = new TableFunctionInternalInitData();
    internal_init_data->SetUserInitData(ref_reaper, user_init_data);
    duckdb_init_set_init_data(init_info, internal_init_data, reinterpret_cast<duckdb_delete_callback_t>(DeleteTableFunctionInternalInitData));
    return env.Undefined();
  }

  // DUCKDB_C_API idx_t duckdb_init_get_column_count(duckdb_init_info info);
  // function init_get_column_count(init_info: TableFunctionInitInfo): number
  Napi::Value init_get_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto column_count = duckdb_init_get_column_count(init_info);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API idx_t duckdb_init_get_column_index(duckdb_init_info info, idx_t column_index);
  // function init_get_column_index(init_info: TableFunctionInitInfo, column_index: number): number
  Napi::Value init_get_column_index(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    // Checked before the call rather than from the return value: 0 comes back
    // for an index out of range, but it is also the first result column.
    CheckIndexInRange(env, column_index, duckdb_init_get_column_count(init_info), "column");
    auto index = duckdb_init_get_column_index(init_info, column_index);
    return Napi::Number::New(env, index);
  }

  // DUCKDB_C_API void duckdb_init_set_max_threads(duckdb_init_info info, idx_t max_threads);
  // function init_set_max_threads(init_info: TableFunctionInitInfo, max_threads: number): void
  Napi::Value init_set_max_threads(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    auto max_threads = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "max_threads");
    duckdb_init_set_max_threads(init_info, max_threads);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_init_set_error(duckdb_init_info info, const char *error);
  // function init_set_error(init_info: TableFunctionInitInfo, error: string): void
  Napi::Value init_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto init_info = GetTableFunctionInitInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_init_set_error(init_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API void *duckdb_function_get_extra_info(duckdb_function_info info);
  // function function_get_extra_info(function_info: TableFunctionInfo): object | undefined
  Napi::Value function_get_extra_info(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetTableFunctionInfoFromExternal(env, info[0]);
    auto internal_extra_info = GetTableFunctionInternalExtraInfoFromFunctionInfo(function_info);
    if (!internal_extra_info || !internal_extra_info->user_extra_info_ref) {
      return env.Undefined();
    }
    return internal_extra_info->user_extra_info_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_function_get_bind_data(duckdb_function_info info);
  // function function_get_bind_data(function_info: TableFunctionInfo): object | undefined
  Napi::Value function_get_bind_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetTableFunctionInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<TableFunctionInternalBindData*>(duckdb_function_get_bind_data(function_info));
    if (!internal_data || !internal_data->user_bind_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_bind_data_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_function_get_init_data(duckdb_function_info info);
  // function function_get_init_data(function_info: TableFunctionInfo): object | undefined
  Napi::Value function_get_init_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetTableFunctionInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<TableFunctionInternalInitData*>(duckdb_function_get_init_data(function_info));
    if (!internal_data || !internal_data->user_init_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_init_data_ref->ref.Value();
  }

  // DUCKDB_C_API void *duckdb_function_get_local_init_data(duckdb_function_info info);
  // function function_get_local_init_data(function_info: TableFunctionInfo): object | undefined
  Napi::Value function_get_local_init_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetTableFunctionInfoFromExternal(env, info[0]);
    auto internal_data = reinterpret_cast<TableFunctionInternalInitData*>(duckdb_function_get_local_init_data(function_info));
    if (!internal_data || !internal_data->user_init_data_ref) {
      return env.Undefined();
    }
    return internal_data->user_init_data_ref->ref.Value();
  }

  // DUCKDB_C_API void duckdb_function_set_error(duckdb_function_info info, const char *error);
  // function function_set_error(function_info: TableFunctionInfo, error: string): void
  Napi::Value function_set_error(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto function_info = GetTableFunctionInfoFromExternal(env, info[0]);
    std::string error = info[1].As<Napi::String>();
    duckdb_function_set_error(function_info, error.c_str());
    return env.Undefined();
  }

  // DUCKDB_C_API idx_t duckdb_table_function_bind_get_result_column_count(duckdb_bind_info info);
  // function table_function_bind_get_result_column_count(bind_info: TableFunctionBindInfo): number
  Napi::Value table_function_bind_get_result_column_count(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto column_count = duckdb_table_function_bind_get_result_column_count(bind_info);
    return Napi::Number::New(env, column_count);
  }

  // DUCKDB_C_API const char *duckdb_table_function_bind_get_result_column_name(duckdb_bind_info info, idx_t col_idx);
  // function table_function_bind_get_result_column_name(bind_info: TableFunctionBindInfo, column_index: number): string
  Napi::Value table_function_bind_get_result_column_name(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto column_name = duckdb_table_function_bind_get_result_column_name(bind_info, column_index);
    if (!column_name) {
      throw Napi::Error::New(env, "Failed to get result column name");
    }
    return Napi::String::New(env, column_name);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_table_function_bind_get_result_column_type(duckdb_bind_info info, idx_t col_idx);
  // function table_function_bind_get_result_column_type(bind_info: TableFunctionBindInfo, column_index: number): LogicalType
  Napi::Value table_function_bind_get_result_column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto bind_info = GetTableFunctionBindInfoFromExternal(env, info[0]);
    auto column_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "column_index");
    auto logical_type = duckdb_table_function_bind_get_result_column_type(bind_info, column_index);
    if (!logical_type) {
      throw Napi::Error::New(env, "Failed to get result column type");
    }
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API void duckdb_execute_tasks(duckdb_database database, idx_t max_tasks);
  // TODO tasks

  // DUCKDB_C_API duckdb_task_state duckdb_create_task_state(duckdb_database database);
  // TODO tasks

  // DUCKDB_C_API void duckdb_execute_tasks_state(duckdb_task_state state);
  // TODO tasks

  // DUCKDB_C_API idx_t duckdb_execute_n_tasks_state(duckdb_task_state state, idx_t max_tasks);
  // TODO tasks

  // DUCKDB_C_API void duckdb_finish_execution(duckdb_task_state state);
  // TODO tasks

  // DUCKDB_C_API bool duckdb_task_state_is_finished(duckdb_task_state state);
  // TODO tasks

  // DUCKDB_C_API void duckdb_destroy_task_state(duckdb_task_state state);
  // TODO tasks

  // DUCKDB_C_API bool duckdb_execution_is_finished(duckdb_connection con);
  // TODO tasks

  // DUCKDB_C_API void duckdb_destroy_value(duckdb_value *value);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_value duckdb_create_varchar(const char *text);
  // function create_varchar(text: string): Value
  Napi::Value create_varchar(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    std::string text = info[0].As<Napi::String>();
    auto value = duckdb_create_varchar_length(text.c_str(), text.size());
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_varchar_length(const char *text, idx_t length);
  // not exposed: JS string includes length

  // DUCKDB_C_API duckdb_value duckdb_create_bool(bool input);
  // function create_bool(input: boolean): Value
  Napi::Value create_bool(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = info[0].As<Napi::Boolean>();
    auto value = duckdb_create_bool(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_int8(int8_t input);
  // function create_int8(input: number): Value
  Napi::Value create_int8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetInt8FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_int8(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uint8(uint8_t input);
  // function create_uint8(input: number): Value
  Napi::Value create_uint8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetUInt8FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_uint8(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_int16(int16_t input);
  // function create_int16(input: number): Value
  Napi::Value create_int16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetInt16FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_int16(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uint16(uint16_t input);
  // function create_uint16(input: number): Value
  Napi::Value create_uint16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetUInt16FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_uint16(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_int32(int32_t input);
  // function create_int32(input: number): Value
  Napi::Value create_int32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetInt32FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_int32(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uint32(uint32_t input);
  // function create_uint32(input: number): Value
  Napi::Value create_uint32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetUInt32FromNumber(env, info[0].As<Napi::Number>());
    auto value = duckdb_create_uint32(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uint64(uint64_t input);
  // function create_uint64(input: bigint): Value
  Napi::Value create_uint64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    bool lossless;
    auto uint64 = info[0].As<Napi::BigInt>().Uint64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of uint64 range");
    }
    auto value = duckdb_create_uint64(uint64);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_int64(int64_t val);
  // function create_int64(int64: bigint): Value
  Napi::Value create_int64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    bool lossless;
    auto int64 = info[0].As<Napi::BigInt>().Int64Value(&lossless);
    if (!lossless) {
      throw Napi::Error::New(env, "bigint out of int64 range");
    }
    auto value = duckdb_create_int64(int64);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_hugeint(duckdb_hugeint input);
  // function create_hugeint(input: bigint): Value
  Napi::Value create_hugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_bigint = info[0].As<Napi::BigInt>();
    auto hugeint = GetHugeIntFromBigInt(env, input_bigint);
    auto value = duckdb_create_hugeint(hugeint);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uhugeint(duckdb_uhugeint input);
  // function create_uhugeint(input: bigint): Value
  Napi::Value create_uhugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_bigint = info[0].As<Napi::BigInt>();
    auto uhugeint = GetUHugeIntFromBigInt(env, input_bigint);
    auto value = duckdb_create_uhugeint(uhugeint);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_bignum(duckdb_bignum input);
  // function create_bignum(input: bigint): Value
  Napi::Value create_bignum(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_bigint = info[0].As<Napi::BigInt>();
    auto bignum = GetBigNumFromBigInt(env, input_bigint);
    auto value = duckdb_create_bignum(bignum);
    duckdb_free(bignum.data);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_decimal(duckdb_decimal input);
  // function create_decimal(input: Decimal): Value
  Napi::Value create_decimal(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto decimal_obj = info[0].As<Napi::Object>();
    auto decimal = GetDecimalFromObject(env, decimal_obj);
    CheckDecimalInRange(env, decimal);
    auto value = duckdb_create_decimal(decimal);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_float(float input);
  // function create_float(input: number): Value
  Napi::Value create_float(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = info[0].As<Napi::Number>().FloatValue();
    auto value = duckdb_create_float(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_double(double input);
  // function create_double(input: number): Value
  Napi::Value create_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = info[0].As<Napi::Number>().DoubleValue();
    auto value = duckdb_create_double(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_date(duckdb_date input);
  // function create_date(input: Date_): Value
  Napi::Value create_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetDateFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_date(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_time(duckdb_time input);
  // function create_time(input: Time): Value
  Napi::Value create_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimeFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_time(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_time_ns(duckdb_time_ns input);
  // function create_time_ns(input: TimeNS): Value
  Napi::Value create_time_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimeNSFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_time_ns(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_time_tz_value(duckdb_time_tz value);
  // function create_time_tz_value(input: TimeTZ): Value
  Napi::Value create_time_tz_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimeTZFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_time_tz_value(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp(duckdb_timestamp input);
  // function create_timestamp(input: Timestamp): Value
  Napi::Value create_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp_tz(duckdb_timestamp input);
  // function create_timestamp_tz(input: Timestamp): Value
  Napi::Value create_timestamp_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp_tz(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp_tz_ns(duckdb_timestamp_ns input);
  // function create_timestamp_tz_ns(input: TimestampNanoseconds): Value
  Napi::Value create_timestamp_tz_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampNanosecondsFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp_tz_ns(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp_s(duckdb_timestamp_s input);
  // function create_timestamp_s(input: TimestampSeconds): Value
  Napi::Value create_timestamp_s(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampSecondsFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp_s(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp_ms(duckdb_timestamp_ms input);
  // function create_timestamp_ms(input: TimestampMilliseconds): Value
  Napi::Value create_timestamp_ms(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampMillisecondsFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp_ms(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_timestamp_ns(duckdb_timestamp_ns input);
  // function create_timestamp_ns(input: TimestampNanoseconds): Value
  Napi::Value create_timestamp_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetTimestampNanosecondsFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_timestamp_ns(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_interval(duckdb_interval input);
  // function create_interval(input: Interval): Value
  Napi::Value create_interval(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input = GetIntervalFromObject(env, info[0].As<Napi::Object>());
    auto value = duckdb_create_interval(input);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_blob(const uint8_t *data, idx_t length);
  // function create_blob(data: Uint8Array): Value
  Napi::Value create_blob(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto array = info[0].As<Napi::Uint8Array>();
    auto data = array.Data();
    auto length = array.ByteLength();
    auto value = duckdb_create_blob(data, length);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_bit(duckdb_bit input);
  // function create_bit(data: Uint8Array): Value
  Napi::Value create_bit(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto array = info[0].As<Napi::Uint8Array>();
    auto data = array.Data();
    auto size = array.ByteLength();
    auto value = duckdb_create_bit({ data, size });
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_uuid(duckdb_uhugeint input);
  // function create_uuid(input: bigint): Value
  Napi::Value create_uuid(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto input_bigint = info[0].As<Napi::BigInt>();
    auto uhugeint = GetUHugeIntFromBigInt(env, input_bigint);
    auto value = duckdb_create_uuid(uhugeint);
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API bool duckdb_get_bool(duckdb_value val);
  // function get_bool(value: Value): boolean
  Napi::Value get_bool(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_bool(value);
    return Napi::Boolean::New(env, output);
  }

  // DUCKDB_C_API int8_t duckdb_get_int8(duckdb_value val);
  // function get_int8(value: Value): number
  Napi::Value get_int8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_int8(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API uint8_t duckdb_get_uint8(duckdb_value val);
  // function get_uint8(value: Value): number
  Napi::Value get_uint8(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_uint8(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API int16_t duckdb_get_int16(duckdb_value val);
  // function get_int16(value: Value): number
  Napi::Value get_int16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_int16(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API uint16_t duckdb_get_uint16(duckdb_value val);
  // function get_uint16(value: Value): number
  Napi::Value get_uint16(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_uint16(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API int32_t duckdb_get_int32(duckdb_value val);
  // function get_int32(value: Value): number
  Napi::Value get_int32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_int32(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API uint32_t duckdb_get_uint32(duckdb_value val);
  // function get_uint32(value: Value): number
  Napi::Value get_uint32(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_uint32(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API int64_t duckdb_get_int64(duckdb_value val);
  // function get_int64(value: Value): bigint
  Napi::Value get_int64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto int64 = duckdb_get_int64(value);
    return Napi::BigInt::New(env, int64);
  }

  // DUCKDB_C_API uint64_t duckdb_get_uint64(duckdb_value val);
  // function get_uint64(value: Value): bigint
  Napi::Value get_uint64(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto uint64 = duckdb_get_uint64(value);
    return Napi::BigInt::New(env, uint64);
  }

  // DUCKDB_C_API duckdb_hugeint duckdb_get_hugeint(duckdb_value val);
  // function get_hugeint(value: Value): bigint
  Napi::Value get_hugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto hugeint = duckdb_get_hugeint(value);
    return MakeBigIntFromHugeInt(env, hugeint);
  }

  // DUCKDB_C_API duckdb_uhugeint duckdb_get_uhugeint(duckdb_value val);
  // function get_uhugeint(value: Value): bigint
  Napi::Value get_uhugeint(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto uhugeint = duckdb_get_uhugeint(value);
    return MakeBigIntFromUHugeInt(env, uhugeint);
  }

  // DUCKDB_C_API duckdb_bignum duckdb_get_bignum(duckdb_value val);
  // function get_bignum(value: Value): bigint
  Napi::Value get_bignum(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto bignum = duckdb_get_bignum(value);
    auto bigint = MakeBigIntFromBigNum(env, bignum);
    duckdb_free(bignum.data);
    return bigint;
  }

  // DUCKDB_C_API duckdb_decimal duckdb_get_decimal(duckdb_value val);
  // function get_decimal(value: Value): Decimal
  Napi::Value get_decimal(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto decimal = duckdb_get_decimal(value);
    return MakeDecimalObject(env, decimal);
  }

  // DUCKDB_C_API float duckdb_get_float(duckdb_value val);
  // function get_float(value: Value): number
  Napi::Value get_float(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_float(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API double duckdb_get_double(duckdb_value val);
  // function get_double(value: Value): number
  Napi::Value get_double(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output = duckdb_get_double(value);
    return Napi::Number::New(env, output);
  }

  // DUCKDB_C_API duckdb_date duckdb_get_date(duckdb_value val);
  // function get_date(value: Value): Date_
  Napi::Value get_date(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto date = duckdb_get_date(value);
    return MakeDateObject(env, date);
  }

  // DUCKDB_C_API duckdb_time duckdb_get_time(duckdb_value val);
  // function get_time(value: Value): Time
  Napi::Value get_time(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto time = duckdb_get_time(value);
    return MakeTimeObject(env, time);
  }

  // DUCKDB_C_API duckdb_time_ns duckdb_get_time_ns(duckdb_value val);
  // function get_time_ns(value: Value): TimeNS
  Napi::Value get_time_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto time = duckdb_get_time_ns(value);
    return MakeTimeNSObject(env, time);
  }

  // DUCKDB_C_API duckdb_time_tz duckdb_get_time_tz(duckdb_value val);
  // function get_time_tz(value: Value): TimeTZ
  Napi::Value get_time_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto time_tz = duckdb_get_time_tz(value);
    return MakeTimeTZObject(env, time_tz);
  }

  // DUCKDB_C_API duckdb_timestamp duckdb_get_timestamp(duckdb_value val);
  // function get_timestamp(value: Value): Timestamp
  Napi::Value get_timestamp(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp = duckdb_get_timestamp(value);
    return MakeTimestampObject(env, timestamp);
  }

  // DUCKDB_C_API duckdb_timestamp duckdb_get_timestamp_tz(duckdb_value val);
  // function get_timestamp_tz(value: Value): Timestamp
  Napi::Value get_timestamp_tz(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp = duckdb_get_timestamp_tz(value);
    return MakeTimestampObject(env, timestamp);
  }

  // DUCKDB_C_API duckdb_timestamp_ns duckdb_get_timestamp_tz_ns(duckdb_value val);
  // function get_timestamp_tz_ns(value: Value): TimestampNanoseconds
  Napi::Value get_timestamp_tz_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp_ns = duckdb_get_timestamp_tz_ns(value);
    return MakeTimestampNanosecondsObject(env, timestamp_ns);
  }

  // DUCKDB_C_API duckdb_timestamp_s duckdb_get_timestamp_s(duckdb_value val);
  // function get_timestamp_s(value: Value): TimestampSeconds
  Napi::Value get_timestamp_s(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp_s = duckdb_get_timestamp_s(value);
    return MakeTimestampSecondsObject(env, timestamp_s);
  }

  // DUCKDB_C_API duckdb_timestamp_ms duckdb_get_timestamp_ms(duckdb_value val);
  // function get_timestamp_ms(value: Value): TimestampMilliseconds
  Napi::Value get_timestamp_ms(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp_ms = duckdb_get_timestamp_ms(value);
    return MakeTimestampMillisecondsObject(env, timestamp_ms);
  }

  // DUCKDB_C_API duckdb_timestamp_ns duckdb_get_timestamp_ns(duckdb_value val);
  // function get_timestamp_ns(value: Value): TimestampNanoseconds
  Napi::Value get_timestamp_ns(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto timestamp_ns = duckdb_get_timestamp_ns(value);
    return MakeTimestampNanosecondsObject(env, timestamp_ns);
  }

  // DUCKDB_C_API duckdb_interval duckdb_get_interval(duckdb_value val);
  // function get_interval(value: Value): Interval
  Napi::Value get_interval(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto interval = duckdb_get_interval(value);
    return MakeIntervalObject(env, interval);
  }

  // DUCKDB_C_API duckdb_logical_type duckdb_get_value_type(duckdb_value val);
  // function get_value_type(value: Value): LogicalType
  Napi::Value get_value_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    // DuckDB's type belongs to the value, so return a copy. The C API can't copy
    // a type directly, but a LIST type copies its child type both when it is
    // created and when the child type is read.
    OwnedLogicalType list_type(duckdb_create_list_type(duckdb_get_value_type(value)));
    return CreateExternalForLogicalType(env, duckdb_list_type_child_type(list_type.type));
  }

  // DUCKDB_C_API duckdb_blob duckdb_get_blob(duckdb_value val);
  // function get_blob(value: Value): Uint8Array
  Napi::Value get_blob(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto blob = duckdb_get_blob(value);
    auto buffer = Napi::Buffer<uint8_t>::Copy(env, reinterpret_cast<uint8_t*>(blob.data), blob.size);
    duckdb_free(blob.data);
    return buffer;
  }

  // DUCKDB_C_API duckdb_bit duckdb_get_bit(duckdb_value val);
  // function get_bit(value: Value): Uint8Array
  Napi::Value get_bit(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto bit = duckdb_get_bit(value);
    auto buffer = Napi::Buffer<uint8_t>::Copy(env, bit.data, bit.size);
    duckdb_free(bit.data);
    return buffer;
  }

  // DUCKDB_C_API duckdb_uhugeint duckdb_get_uuid(duckdb_value val);
  // function get_uuid(value: Value): bigint
  Napi::Value get_uuid(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto uhugeint = duckdb_get_uuid(value);
    return MakeBigIntFromUHugeInt(env, uhugeint);
  }

  // DUCKDB_C_API char *duckdb_get_varchar(duckdb_value value);
  // function get_varchar(value: Value): string
  Napi::Value get_varchar(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto varchar = duckdb_get_varchar(value);
    auto str = Napi::String::New(env, varchar);
    duckdb_free(varchar);
    return str;
  }

  // DUCKDB_C_API duckdb_value duckdb_create_struct_value(duckdb_logical_type type, duckdb_value *values);
  // function create_struct_value(logical_type: LogicalType, values: readonly Value[]): Value
  Napi::Value create_struct_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto values_array = info[1].As<Napi::Array>();
    auto values_count = values_array.Length();
    // If there are no values, we still need a valid data pointer, so create a single element vector containing a null.
    std::vector<duckdb_value> values_vector(values_count > 0 ? values_count : 1);
    values_vector[0] = nullptr;
    for (uint32_t i = 0; i < values_count; i++) {
      values_vector[i] = GetValueFromExternal(env, values_array.Get(i));
    }
    auto value = duckdb_create_struct_value(logical_type, values_vector.data());
    if (!value) {
      throw Napi::Error::New(env, "Failed to create struct value");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_list_value(duckdb_logical_type type, duckdb_value *values, idx_t value_count);
  // function create_list_value(logical_type: LogicalType, values: readonly Value[]): Value
  Napi::Value create_list_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto values_array = info[1].As<Napi::Array>();
    auto values_count = values_array.Length();
    // If there are no values, we still need a valid data pointer, so create a single element vector containing a null.
    std::vector<duckdb_value> values_vector(values_count > 0 ? values_count : 1);
    values_vector[0] = nullptr;
    for (uint32_t i = 0; i < values_count; i++) {
      values_vector[i] = GetValueFromExternal(env, values_array.Get(i));
    }
    auto value = duckdb_create_list_value(logical_type, values_vector.data(), values_count);
    if (!value) {
      throw Napi::Error::New(env, "Failed to create list value");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_array_value(duckdb_logical_type type, duckdb_value *values, idx_t value_count);
  // function create_array_value(logical_type: LogicalType, values: readonly Value[]): Value
  Napi::Value create_array_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto values_array = info[1].As<Napi::Array>();
    auto values_count = values_array.Length();
    // If there are no values, we still need a valid data pointer, so create a single element vector containing a null.
    std::vector<duckdb_value> values_vector(values_count > 0 ? values_count : 1);
    values_vector[0] = nullptr;
    for (uint32_t i = 0; i < values_count; i++) {
      values_vector[i] = GetValueFromExternal(env, values_array.Get(i));
    }
    auto value = duckdb_create_array_value(logical_type, values_vector.data(), values_count);
    if (!value) {
      throw Napi::Error::New(env, "Failed to create array value");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_map_value(duckdb_logical_type map_type, duckdb_value *keys, duckdb_value *values, idx_t entry_count);
  // function create_map_value(map_type: LogicalType, keys: readonly Value[], values: readonly Value[]): Value
  Napi::Value create_map_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto map_type = GetLogicalTypeFromExternal(env, info[0]);
    auto keys_array = info[1].As<Napi::Array>();
    auto keys_count = keys_array.Length();
    auto values_array = info[2].As<Napi::Array>();
    auto values_count = values_array.Length();
    if (keys_count != values_count) {
      throw Napi::Error::New(env, "Failed to create map value: must have same number of keys and values");
    }
    auto entry_count = keys_count;
    // If there are no entries, we still need valid data pointers, so create single element vectors containing a null.
    std::vector<duckdb_value> keys_vector(entry_count > 0 ? entry_count : 1);
    keys_vector[0] = nullptr;
    std::vector<duckdb_value> values_vector(entry_count > 0 ? entry_count : 1);
    values_vector[0] = nullptr;
    for (uint32_t i = 0; i < entry_count; i++) {
      keys_vector[i] = GetValueFromExternal(env, keys_array.Get(i));
      values_vector[i] = GetValueFromExternal(env, values_array.Get(i));
    }
    auto value = duckdb_create_map_value(map_type, keys_vector.data(), values_vector.data(), entry_count);
    if (!value) {
      throw Napi::Error::New(env, "Failed to create map value");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_union_value(duckdb_logical_type union_type, idx_t tag_index, duckdb_value value);
  // function create_union_value(union_type: LogicalType, tag_index: number, value: Value): Value
  Napi::Value create_union_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto union_type = GetLogicalTypeFromExternal(env, info[0]);
    auto tag_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "tag_index");
    auto value = GetValueFromExternal(env, info[2]);
    auto union_value = duckdb_create_union_value(union_type, tag_index, value);
    if (!union_value) {
      throw Napi::Error::New(env, "Failed to create union value");
    }
    return CreateExternalForValue(env, union_value);
  }

  // DUCKDB_C_API idx_t duckdb_get_map_size(duckdb_value value);
  // function get_map_size(value: Value): number
  Napi::Value get_map_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto size = duckdb_get_map_size(value);
    return Napi::Number::New(env, size);
  }

  // DUCKDB_C_API duckdb_value duckdb_get_map_key(duckdb_value value, idx_t index);
  // function get_map_key(value: Value, index: number): Value
  Napi::Value get_map_key(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto output_key = duckdb_get_map_key(value, index);
    if (!output_key) {
      throw Napi::Error::New(env, "Failed to get map key");
    }
    return CreateExternalForValue(env, output_key);
  }

  // DUCKDB_C_API duckdb_value duckdb_get_map_value(duckdb_value value, idx_t index);
  // function get_map_value(value: Value, index: number): Value
  Napi::Value get_map_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto output_value = duckdb_get_map_value(value, index);
    if (!output_value) {
      throw Napi::Error::New(env, "Failed to get map value");
    }
    return CreateExternalForValue(env, output_value);
  }

  // DUCKDB_C_API bool duckdb_is_null_value(duckdb_value value);
  // function is_null_value(value: Value): boolean
  Napi::Value is_null_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto is_null = duckdb_is_null_value(value);
    return Napi::Boolean::New(env, is_null);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_null_value(void);
  // function create_null_value(): Value
  Napi::Value create_null_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = duckdb_create_null_value();
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API idx_t duckdb_get_list_size(duckdb_value value);
  // function get_list_size(value: Value): number
  Napi::Value get_list_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto size = duckdb_get_list_size(value);
    return Napi::Number::New(env, size);
  }

  // DUCKDB_C_API duckdb_value duckdb_get_list_child(duckdb_value value, idx_t index);
  // function get_list_child(value: Value, index: number): Value
  Napi::Value get_list_child(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto output_value = duckdb_get_list_child(value, index);
    if (!output_value) {
      throw Napi::Error::New(env, "Failed to get list child");
    }
    return CreateExternalForValue(env, output_value);
  }

  // DUCKDB_C_API duckdb_value duckdb_create_enum_value(duckdb_logical_type type, uint64_t value);
  // function create_enum_value(logical_type: LogicalType, value: number): Value
  Napi::Value create_enum_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto input_value = GetUInt32FromNumber(env, info[1].As<Napi::Number>());
    auto value = duckdb_create_enum_value(logical_type, input_value);
    if (!value) {
      throw Napi::Error::New(env, "Failed to create enum value");
    }
    return CreateExternalForValue(env, value);
  }

  // DUCKDB_C_API uint64_t duckdb_get_enum_value(duckdb_value value);
  // function get_enum_value(value: Value): number
  Napi::Value get_enum_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto output_value = duckdb_get_enum_value(value);
    return Napi::Number::New(env, output_value);
  }

  // DUCKDB_C_API duckdb_value duckdb_get_struct_child(duckdb_value value, idx_t index);
  // function get_struct_child(value: Value, index: number): Value
  Napi::Value get_struct_child(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto value = GetValueFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto output_value = duckdb_get_struct_child(value, index);
    if (!output_value) {
      throw Napi::Error::New(env, "Failed to get struct child");
    }
    return CreateExternalForValue(env, output_value);
  }

  // DUCKDB_C_API char *duckdb_value_to_string(duckdb_value value);
  // TODO value to string

  // #ifndef DUCKDB_API_NO_DEPRECATED

  // DUCKDB_C_API bool duckdb_value_boolean(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API int8_t duckdb_value_int8(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API int16_t duckdb_value_int16(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API int32_t duckdb_value_int32(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API int64_t duckdb_value_int64(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_hugeint duckdb_value_hugeint(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_uhugeint duckdb_value_uhugeint(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_decimal duckdb_value_decimal(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API uint8_t duckdb_value_uint8(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API uint16_t duckdb_value_uint16(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API uint32_t duckdb_value_uint32(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API uint64_t duckdb_value_uint64(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API float duckdb_value_float(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API double duckdb_value_double(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_date duckdb_value_date(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_time duckdb_value_time(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_timestamp duckdb_value_timestamp(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_interval duckdb_value_interval(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API char *duckdb_value_varchar(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_string duckdb_value_string(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API char *duckdb_value_varchar_internal(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_string duckdb_value_string_internal(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API duckdb_blob duckdb_value_blob(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // DUCKDB_C_API bool duckdb_value_is_null(duckdb_result *result, idx_t col, idx_t row);
  // deprecated

  // #endif

  // DUCKDB_C_API duckdb_vector duckdb_create_vector(duckdb_logical_type type, idx_t capacity);
  // function create_vector(logical_type: LogicalType, capacity: number): Vector
  Napi::Value create_vector(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto logical_type = GetLogicalTypeFromExternal(env, info[0]);
    auto capacity = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "capacity");
    // vector_reference_value gives even an empty vector one row.
    CheckVectorSize(env, logical_type, std::max<idx_t>(capacity, 1), VectorAllocation::CreateVector);
    auto vector = duckdb_create_vector(logical_type, capacity);
    if (!vector) {
      throw Napi::Error::New(env, "Failed to create vector");
    }
    ZeroStringData(vector, 0, capacity);
    return CreateExternalForOwnedVector(env, vector, capacity);
  }

  // DUCKDB_C_API void duckdb_destroy_vector(duckdb_vector *vector);
  // not exposed: destroyed in finalizer

  // DUCKDB_C_API duckdb_logical_type duckdb_vector_get_column_type(duckdb_vector vector);
  // function vector_get_column_type(vector: Vector): LogicalType
  Napi::Value vector_get_column_type(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector = GetVectorFromExternal(env, info[0]);
    auto logical_type = duckdb_vector_get_column_type(vector);
    return CreateExternalForLogicalType(env, logical_type);
  }

  // DUCKDB_C_API void *duckdb_vector_get_data(duckdb_vector vector);
  // function vector_get_data(vector: Vector, byte_count: number): Uint8Array
  Napi::Value vector_get_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto byte_count = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "byte_count");
    CheckByteRangeInBounds(env, 0, byte_count, GetVectorDataByteCapacity(*vector_holder_ptr),
      "Vector data range out of bounds");
    void *data = duckdb_vector_get_data(vector_holder_ptr->vector);
    return Napi::Buffer<uint8_t>::NewOrCopy(env, reinterpret_cast<uint8_t*>(data), byte_count);
  }

  // DUCKDB_C_API uint64_t *duckdb_vector_get_validity(duckdb_vector vector);
  // function vector_get_validity(vector: Vector, byte_count: number): Uint8Array
  Napi::Value vector_get_validity(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto byte_count = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "byte_count");
    CheckByteRangeInBounds(env, 0, byte_count, GetVectorValidityByteCapacity(*vector_holder_ptr),
      "Vector validity range out of bounds");
    uint64_t *data = duckdb_vector_get_validity(vector_holder_ptr->vector);
    if (!data) {
      return env.Null();
    }
    return Napi::Buffer<uint8_t>::NewOrCopy(env, reinterpret_cast<uint8_t*>(data), byte_count);
  }

  // DUCKDB_C_API void duckdb_vector_ensure_validity_writable(duckdb_vector vector);
  // function vector_ensure_validity_writable(vector: Vector): void
  Napi::Value vector_ensure_validity_writable(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector = GetVectorFromExternal(env, info[0]);
    duckdb_vector_ensure_validity_writable(vector);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_vector_assign_string_element(duckdb_vector vector, idx_t index, const char *str);
  // function vector_assign_string_element(vector: Vector, index: number, str: string): void
  Napi::Value vector_assign_string_element(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto vector = GetStringVectorRowFromExternal(env, info[0], index);
    std::string str = info[2].As<Napi::String>();
    auto size = str.size();
    // Use the _len variant to handle embedded null characters.
    duckdb_vector_assign_string_element_len(vector, index, str.c_str(), size);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_vector_assign_string_element_len(duckdb_vector vector, idx_t index, const char *str, idx_t str_len);
  // function vector_assign_string_element_len(vector: Vector, index: number, data: Uint8Array): void
  Napi::Value vector_assign_string_element_len(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    auto vector = GetStringVectorRowFromExternal(env, info[0], index);
    auto array = info[2].As<Napi::Uint8Array>();
    auto data = reinterpret_cast<const char *>(array.Data());
    auto length = array.ByteLength();
    duckdb_vector_assign_string_element_len(vector, index, data, length);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_unsafe_vector_assign_string_element_len(duckdb_vector vector, idx_t index, const char *str, idx_t str_len);
  // TODO utf8

  // DUCKDB_C_API duckdb_vector duckdb_list_vector_get_child(duckdb_vector vector);
  // function list_vector_get_child(vector: Vector): Vector
  Napi::Value list_vector_get_child(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetListVectorHolderFromExternal(env, info[0]);
    auto child = duckdb_list_vector_get_child(vector_holder_ptr->vector);
    return CreateExternalForChildVector(env, child, *vector_holder_ptr, ChildVectorKind::List);
  }

  // DUCKDB_C_API idx_t duckdb_list_vector_get_size(duckdb_vector vector);
  // function list_vector_get_size(vector: Vector): number
  Napi::Value list_vector_get_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector = GetListVectorFromExternal(env, info[0]);
    auto size = duckdb_list_vector_get_size(vector);
    return Napi::Number::New(env, size);
  }

  // DUCKDB_C_API duckdb_state duckdb_list_vector_set_size(duckdb_vector vector, idx_t size);
  // function list_vector_set_size(vector: Vector, size: number): void
  Napi::Value list_vector_set_size(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector = GetListVectorFromExternal(env, info[0]);
    auto size = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "size");
    auto old_size = duckdb_list_vector_get_size(vector);
    duckdb_list_vector_set_size(vector, size);
    // Rows the child gains are uninitialized.
    ZeroStringData(duckdb_list_vector_get_child(vector), old_size, size);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_state duckdb_list_vector_reserve(duckdb_vector vector, idx_t required_capacity);
  // function list_vector_reserve(vector: Vector, required_capacity: number): void
  Napi::Value list_vector_reserve(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector = GetListVectorFromExternal(env, info[0]);
    auto required_capacity = GetUInt32FromNumber(env, info[1].As<Napi::Number>(), "required_capacity");
    duckdb_list_vector_reserve(vector, required_capacity);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_vector duckdb_struct_vector_get_child(duckdb_vector vector, idx_t index);
  // function struct_vector_get_child(vector: Vector, index: number): Vector
  Napi::Value struct_vector_get_child(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "index");
    CheckIndexInRange(env, index, vector_holder_ptr->struct_child_count, "struct entry");
    auto child = duckdb_struct_vector_get_child(vector_holder_ptr->vector, index);
    return CreateExternalForChildVector(env, child, *vector_holder_ptr, ChildVectorKind::Struct);
  }

  // DUCKDB_C_API duckdb_vector duckdb_array_vector_get_child(duckdb_vector vector);
  // function array_vector_get_child(vector: Vector): Vector
  Napi::Value array_vector_get_child(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetArrayVectorHolderFromExternal(env, info[0]);
    auto child = duckdb_array_vector_get_child(vector_holder_ptr->vector);
    return CreateExternalForChildVector(env, child, *vector_holder_ptr, ChildVectorKind::Array);
  }

  // DUCKDB_C_API void duckdb_slice_vector(duckdb_vector vector, duckdb_selection_vector sel, idx_t len);
  // TODO vector manipulation

  // DUCKDB_C_API void duckdb_vector_copy_sel(duckdb_vector src, duckdb_vector dst, duckdb_selection_vector sel, idx_t src_count, idx_t src_offset, idx_t dst_offset);
  // TODO vector manipulation

  // DUCKDB_C_API void duckdb_vector_reference_value(duckdb_vector vector, duckdb_value value);
  // function vector_reference_value(vector: Vector, value: Value): void
  Napi::Value vector_reference_value(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto value = GetValueFromExternal(env, info[1]);
    auto &owner = vector_holder_ptr->owner;
    if (!owner || owner->vector != vector_holder_ptr->vector) {
      throw Napi::Error::New(env, "vector_reference_value accepts only a vector from create_vector");
    }
    OwnedLogicalType vector_type(duckdb_vector_get_column_type(vector_holder_ptr->vector));
    if (!LayoutsMatch(vector_type.type, duckdb_get_value_type(value))) {
      throw Napi::Error::New(env, "vector_reference_value needs a value of the vector's type");
    }
    duckdb_vector_reference_value(vector_holder_ptr->vector, value);
    // One row, in new memory.
    vector_holder_ptr->row_capacity = 1;
    owner->generation++;
    vector_holder_ptr->owner_generation = owner->generation;
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_vector_reference_vector(duckdb_vector to_vector, duckdb_vector from_vector);
  // TODO vector manipulation

  // DUCKDB_C_API bool duckdb_validity_row_is_valid(uint64_t *validity, idx_t row);
  // function validity_row_is_valid(validity: Uint8Array | null, row_index: number): boolean
  Napi::Value validity_row_is_valid(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto row_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "row_index");
    // Unlike the setters, this one takes a null mask, meaning every row is
    // valid. There is no buffer then, so nothing to bound.
    uint64_t *validity = nullptr;
    if (!info[0].IsNull()) {
      auto mask = info[0].As<Napi::Uint8Array>();
      CheckValidityRowInRange(env, mask, row_index);
      validity = reinterpret_cast<uint64_t*>(mask.Data());
    }
    auto valid = duckdb_validity_row_is_valid(validity, row_index);
    return Napi::Boolean::New(env, valid);
  }

  // DUCKDB_C_API void duckdb_validity_set_row_validity(uint64_t *validity, idx_t row, bool valid);
  // function validity_set_row_validity(validity: Uint8Array, row_index: number, valid: boolean): void
  Napi::Value validity_set_row_validity(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto mask = info[0].As<Napi::Uint8Array>();
    auto row_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "row_index");
    auto valid = info[2].As<Napi::Boolean>();
    CheckValidityRowInRange(env, mask, row_index);
    auto validity = reinterpret_cast<uint64_t*>(mask.Data());
    duckdb_validity_set_row_validity(validity, row_index, valid);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_validity_set_row_invalid(uint64_t *validity, idx_t row);
  // function validity_set_row_invalid(validity: Uint8Array, row_index: number): void
  Napi::Value validity_set_row_invalid(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto mask = info[0].As<Napi::Uint8Array>();
    auto row_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "row_index");
    CheckValidityRowInRange(env, mask, row_index);
    auto validity = reinterpret_cast<uint64_t*>(mask.Data());
    duckdb_validity_set_row_invalid(validity, row_index);
    return env.Undefined();
  }

  // DUCKDB_C_API void duckdb_validity_set_row_valid(uint64_t *validity, idx_t row);
  // function validity_set_row_valid(validity: Uint8Array, row_index: number): void
  Napi::Value validity_set_row_valid(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto mask = info[0].As<Napi::Uint8Array>();
    auto row_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "row_index");
    CheckValidityRowInRange(env, mask, row_index);
    auto validity = reinterpret_cast<uint64_t*>(mask.Data());
    duckdb_validity_set_row_valid(validity, row_index);
    return env.Undefined();
  }

  // DUCKDB_C_API duckdb_selection_vector duckdb_create_selection_vector(idx_t size);
  // TODO selection vector

  // DUCKDB_C_API void duckdb_destroy_selection_vector(duckdb_selection_vector sel);
  // TODO selection vector

  // DUCKDB_C_API sel_t *duckdb_selection_vector_get_data_ptr(duckdb_selection_vector sel);
  // TODO selection vector

  // ADDED
  // function vector_get_string_data(vector: Vector, row_index: number): Uint8Array | null
  Napi::Value vector_get_string_data(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto row_index = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "row_index");
    auto vector = GetStringVectorRowFromExternal(env, info[0], row_index);
    // A NULL row's string_t may never have been written.
    auto validity = duckdb_vector_get_validity(vector);
    if (validity && !duckdb_validity_row_is_valid(validity, row_index)) {
      return env.Null();
    }
    auto string = &reinterpret_cast<duckdb_string_t*>(duckdb_vector_get_data(vector))[row_index];
    auto data = reinterpret_cast<const uint8_t*>(duckdb_string_t_data(string));
    return Napi::Buffer<uint8_t>::NewOrCopy(env, const_cast<uint8_t*>(data), duckdb_string_t_length(*string));
  }

  // ADDED
  // function copy_data_to_vector(target_vector: Vector, target_byte_offset: number, source_buffer: ArrayBuffer, source_byte_offset: number, source_byte_count: number): void
  Napi::Value copy_data_to_vector(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto target_vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto target_byte_offset = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "target_byte_offset");
    auto source_buffer = info[2].As<Napi::ArrayBuffer>();
    auto source_byte_offset = GetNonNegativeSafeIntegerFromNumber(env, info[3].As<Napi::Number>(), "source_byte_offset");
    auto source_byte_count = GetNonNegativeSafeIntegerFromNumber(env, info[4].As<Napi::Number>(), "source_byte_count");
    CheckByteRangeInBounds(env, source_byte_offset, source_byte_count, source_buffer.ByteLength(),
      "Source data range out of bounds");
    CheckByteRangeInBounds(env, target_byte_offset, source_byte_count, GetVectorDataByteCapacity(*target_vector_holder_ptr),
      "Vector data range out of bounds");
    auto source_data = reinterpret_cast<uint8_t*>(source_buffer.Data());
    auto target_data = reinterpret_cast<uint8_t*>(duckdb_vector_get_data(target_vector_holder_ptr->vector));
    memcpy(target_data + target_byte_offset, source_data + source_byte_offset, source_byte_count);
    return env.Undefined();
  }

  // ADDED
  // function copy_data_to_vector_validity(target_vector: Vector, target_byte_offset: number, source_buffer: ArrayBuffer, source_byte_offset: number, source_byte_count: number): void
  Napi::Value copy_data_to_vector_validity(const Napi::CallbackInfo& info) {
    auto env = info.Env();
    auto target_vector_holder_ptr = GetVectorHolderFromExternal(env, info[0]);
    auto target_byte_offset = GetNonNegativeSafeIntegerFromNumber(env, info[1].As<Napi::Number>(), "target_byte_offset");
    auto source_buffer = info[2].As<Napi::ArrayBuffer>();
    auto source_byte_offset = GetNonNegativeSafeIntegerFromNumber(env, info[3].As<Napi::Number>(), "source_byte_offset");
    auto source_byte_count = GetNonNegativeSafeIntegerFromNumber(env, info[4].As<Napi::Number>(), "source_byte_count");
    CheckByteRangeInBounds(env, source_byte_offset, source_byte_count, source_buffer.ByteLength(),
      "Source data range out of bounds");
    CheckByteRangeInBounds(env, target_byte_offset, source_byte_count, GetVectorValidityByteCapacity(*target_vector_holder_ptr),
      "Vector validity range out of bounds");
    auto source_data = reinterpret_cast<uint8_t*>(source_buffer.Data());
    auto target_data = reinterpret_cast<uint8_t*>(duckdb_vector_get_validity(target_vector_holder_ptr->vector));
    // Null until vector_ensure_validity_writable.
    if (!target_data) {
      throw Napi::Error::New(env, "Vector validity is not writable; call vector_ensure_validity_writable first");
    }
    memcpy(target_data + target_byte_offset, source_data + source_byte_offset, source_byte_count);
    return env.Undefined();
  }

};

NODE_API_ADDON(DuckDBNodeAddon)

/*

548 DUCKDB_C_API
    384 function
     32 not exposed
     41 deprecated
     91 TODO
       12 aggregate function
        4 aggregate function set
        1 appender create query
        1 appender error data
        2 appender columns
        1 appender default
        8 arrow
       12 cast function
        5 profiling info
        4 expression
        1 register logical type
        5 error data
        2 utf8
        4 replacement scan
        4 scalar function set
        2 scalar function expression
        8 table description
        8 tasks
        1 value to string
        3 vector manipulation
        3 selection vector
  3 ADDED
---
551 total

regexes:
// DUCKDB_C_API.*\n  // (function|not exposed|deprecated|TODO)
// DUCKDB_C_API.*\n  // (function)
// DUCKDB_C_API.*\n  // (not exposed)
// DUCKDB_C_API.*\n  // (deprecated)
// DUCKDB_C_API.*\n  // (TODO)
// (ADDED)

*/
