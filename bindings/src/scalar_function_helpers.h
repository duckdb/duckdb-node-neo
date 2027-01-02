#pragma once

#include "connection_interrupter.h"
#include "externals.h"
#include "duckdb_thread_callback.h"
#include "type_tags.h"
#include "napi_ref_reaper.h"
#include <memory>

// Scalar functions
//
// Everything specific to the scalar function family lives here, including its
// external: the object behind that external is ScalarFunctionHolder, which owns
// family-specific state and so does not belong in externals.h. Later function
// families should follow the same shape.

// Bind data

// Every bound scalar function has one.
struct ScalarFunctionInternalBindData {
  // For the connection that bound the function. Null if it isn't known. The same
  // connection runs it, except in an index expression, which was bound by the
  // connection that created the index.
  std::shared_ptr<DuckDBConnectionInterrupter> interrupter;
  // Null unless the bind function set bind data.
  std::shared_ptr<ManagedObjectReference> user_bind_data_ref;

  void SetUserBindData(const std::shared_ptr<NapiRefReaper> &reaper, Napi::Object user_bind_data) {
    user_bind_data_ref = user_bind_data.IsUndefined() ? nullptr : MakeManagedObjectReference(reaper, user_bind_data);
  }
};

// Called by DuckDB when the bound expression is destroyed, on whatever thread
// tears down the plan. Dropping the last reference hands it to the reaper, which
// deletes it on the JS thread.
inline void DeleteScalarFunctionInternalBindData(ScalarFunctionInternalBindData *internal_bind_data) {
  delete internal_bind_data;
}

// Called by DuckDB when the bound expression is copied, also on an arbitrary
// thread. Sharing the references makes this refcount bumps, so no N-API call is
// made here.
//
// No test covers this: 18 query shapes were tried (common subexpressions, filter
// pushdown, joins, set operations, windows, subqueries, CTAS, repeated execution
// of a prepared statement) and DuckDB 1.5.5 did not copy the bind data for any of
// them. Registering the copy callback is still correct, and sharing the reference
// means the path is safe if it is ever reached.
inline ScalarFunctionInternalBindData *CopyScalarFunctionInternalBindData(ScalarFunctionInternalBindData *internal_bind_data) {
  if (!internal_bind_data) {
    return nullptr;
  }
  return new ScalarFunctionInternalBindData(*internal_bind_data);
}

// One call to the bind callback.
struct ScalarFunctionBindCall {
  duckdb_bind_info info;
  // Owned by DuckDB, like info.
  ScalarFunctionInternalBindData *internal_bind_data;
};

// Info externals
//
// These wrap duckdb_bind_info and duckdb_function_info, which the C API also
// reuses for other function families. The struct behind each handle differs per
// family and is reinterpret_cast with no check, so a scalar handle passed to a
// table function accessor would corrupt memory. The per-family tags make that a
// thrown error instead.
//
// None of these is ever created explicitly; all are passed in to callbacks, and
// throw once the callback returns (see "Callback scopes" in externals.h).

inline Napi::External<duckdb_callback_handle_holder<ScalarFunctionBindCall>> CreateExternalForScalarFunctionBindInfo(Napi::Env env, const ScalarFunctionBindCall &bind_call, const DuckDBCallbackScope &callback_scope) {
  return CreateExternalForCallbackHandle(env, ScalarFunctionBindInfoTypeTag, bind_call, callback_scope);
}

inline ScalarFunctionBindCall GetScalarFunctionBindCallFromExternal(Napi::Env env, Napi::Value value) {
  return GetCallbackInfoFromExternal<ScalarFunctionBindCall>(env, ScalarFunctionBindInfoTypeTag, value, "Invalid scalar function bind info argument");
}

inline duckdb_bind_info GetScalarFunctionBindInfoFromExternal(Napi::Env env, Napi::Value value) {
  return GetScalarFunctionBindCallFromExternal(env, value).info;
}

inline Napi::External<duckdb_callback_handle_holder<duckdb_init_info>> CreateExternalForScalarFunctionInitInfo(Napi::Env env, duckdb_init_info init_info, const DuckDBCallbackScope &callback_scope) {
  return CreateExternalForCallbackHandle(env, ScalarFunctionInitInfoTypeTag, init_info, callback_scope);
}

inline duckdb_init_info GetScalarFunctionInitInfoFromExternal(Napi::Env env, Napi::Value value) {
  return GetCallbackInfoFromExternal<duckdb_init_info>(env, ScalarFunctionInitInfoTypeTag, value, "Invalid scalar function init info argument");
}

inline Napi::External<duckdb_callback_handle_holder<duckdb_function_info>> CreateExternalForScalarFunctionInfo(Napi::Env env, duckdb_function_info function_info, const DuckDBCallbackScope &callback_scope) {
  return CreateExternalForCallbackHandle(env, ScalarFunctionInfoTypeTag, function_info, callback_scope);
}

inline duckdb_function_info GetScalarFunctionInfoFromExternal(Napi::Env env, Napi::Value value) {
  return GetCallbackInfoFromExternal<duckdb_function_info>(env, ScalarFunctionInfoTypeTag, value, "Invalid scalar function info argument");
}

// Callbacks

struct ScalarFunctionBindCallbackTraits {
  using Payload = ScalarFunctionBindCall;

  static const char *ResourceName() {
    return "ScalarFunctionBind";
  }

  static void Call(Napi::Env env, Napi::Function callback, const Payload &payload, const DuckDBCallbackScope &callback_scope) {
    callback.Call(
      env.Undefined(),
      {
        CreateExternalForScalarFunctionBindInfo(env, payload, callback_scope)
      }
    );
  }

  static void SetError(const Payload &payload, const char *message) {
    duckdb_scalar_function_bind_set_error(payload.info, message);
  }
};

struct ScalarFunctionInitCallbackTraits {
  using Payload = duckdb_init_info;

  static const char *ResourceName() {
    return "ScalarFunctionInit";
  }

  static void Call(Napi::Env env, Napi::Function callback, const Payload &payload, const DuckDBCallbackScope &callback_scope) {
    callback.Call(
      env.Undefined(),
      {
        CreateExternalForScalarFunctionInitInfo(env, payload, callback_scope)
      }
    );
  }

  static void SetError(const Payload &payload, const char *message) {
    duckdb_scalar_function_init_set_error(payload, message);
  }
};

struct ScalarFunctionMainCallbackTraits {
  struct Payload {
    duckdb_function_info info;
    duckdb_data_chunk input;
    duckdb_vector output;
  };

  static const char *ResourceName() {
    return "ScalarFunctionMain";
  }

  static void Call(Napi::Env env, Napi::Function callback, const Payload &payload, const DuckDBCallbackScope &callback_scope) {
    // DuckDB's flattened input may hold only its rows; the output holds as many.
    auto input_size = duckdb_data_chunk_get_size(payload.input);
    OwnedLogicalType output_type(duckdb_vector_get_column_type(payload.output));
    CheckChunkVectorSize(env, output_type.type);
    ZeroStringData(payload.output, output_type.type, 0, input_size);
    callback.Call(
      env.Undefined(),
      {
        CreateExternalForScalarFunctionInfo(env, payload.info, callback_scope),
        CreateExternalForCallbackDataChunk(env, payload.input, input_size, true, callback_scope),
        CreateExternalForCallbackVector(env, payload.output, input_size, callback_scope)
      }
    );
  }

  static void SetError(const Payload &payload, const char *message) {
    duckdb_scalar_function_set_error(payload.info, message);
  }
};

// Extra info

struct ScalarFunctionInternalExtraInfo {
  DuckDBThreadCallback<ScalarFunctionBindCallbackTraits> bind_callback;
  DuckDBThreadCallback<ScalarFunctionInitCallbackTraits> init_callback;
  DuckDBThreadCallback<ScalarFunctionMainCallbackTraits> main_callback;
  std::shared_ptr<ManagedObjectReference> user_extra_info_ref;
  // Recorded by register_scalar_function.
  std::shared_ptr<duckdb_function_database_record> database_record = std::make_shared<duckdb_function_database_record>();

  explicit ScalarFunctionInternalExtraInfo(const std::shared_ptr<NapiRefReaper> &env_state)
    : bind_callback(env_state), init_callback(env_state), main_callback(env_state) {}

  void SetBindFunction(Napi::Env env, Napi::Function func) {
    bind_callback.Set(env, func);
  }

  void SetInitFunction(Napi::Env env, Napi::Function func) {
    init_callback.Set(env, func);
  }

  void SetMainFunction(Napi::Env env, Napi::Function func) {
    main_callback.Set(env, func);
  }

  void SetUserExtraInfo(const std::shared_ptr<NapiRefReaper> &reaper, Napi::Object user_extra_info) {
    user_extra_info_ref = user_extra_info.IsUndefined() ? nullptr : MakeManagedObjectReference(reaper, user_extra_info);
  }
};

inline void DeleteScalarFunctionInternalExtraInfo(ScalarFunctionInternalExtraInfo *internal_extra_info) {
  delete internal_extra_info;
}

// External

inline void ScalarFunctionBindFunction(duckdb_bind_info info);

struct ScalarFunctionHolder {
  duckdb_scalar_function scalar_function;
  ScalarFunctionInternalExtraInfo *internal_extra_info;

  ScalarFunctionHolder(duckdb_scalar_function scalar_function_in): scalar_function(scalar_function_in), internal_extra_info(nullptr) {}

  ~ScalarFunctionHolder() {
    // duckdb_destroy_scalar_function is a no-op if already destroyed
    duckdb_destroy_scalar_function(&scalar_function);
  }

  ScalarFunctionInternalExtraInfo *EnsureInternalExtraInfo(const std::shared_ptr<NapiRefReaper> &env_state) {
    if (!internal_extra_info) {
      internal_extra_info = new ScalarFunctionInternalExtraInfo(env_state);
      duckdb_scalar_function_set_extra_info(scalar_function, internal_extra_info, reinterpret_cast<duckdb_delete_callback_t>(DeleteScalarFunctionInternalExtraInfo));
      duckdb_scalar_function_set_bind(scalar_function, &ScalarFunctionBindFunction);
    }
    return internal_extra_info;
  }
};

inline ScalarFunctionHolder *CreateScalarFunctionHolder(duckdb_scalar_function scalar_function) {
  return new ScalarFunctionHolder(scalar_function);
}

inline void FinalizeScalarFunctionHolder(Napi::BasicEnv, ScalarFunctionHolder *holder) {
  delete holder;
}

inline Napi::External<ScalarFunctionHolder> CreateExternalForScalarFunction(Napi::Env env, duckdb_scalar_function scalar_function) {
  return CreateExternal<ScalarFunctionHolder>(env, ScalarFunctionTypeTag, CreateScalarFunctionHolder(scalar_function), FinalizeScalarFunctionHolder);
}

inline ScalarFunctionHolder *GetScalarFunctionHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<ScalarFunctionHolder>(env, ScalarFunctionTypeTag, value, "Invalid scalar function argument");
}

// For everything but destroy. Destroying frees DuckDB's function object and,
// through its delete callback, the internal extra info, so a setter on a
// destroyed handle would write into freed memory.
inline ScalarFunctionHolder *GetLiveScalarFunctionHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto holder = GetScalarFunctionHolderFromExternal(env, value);
  if (!holder->scalar_function) {
    throw Napi::Error::New(env, "Scalar function has been destroyed");
  }
  return holder;
}

inline duckdb_scalar_function GetScalarFunctionFromExternal(Napi::Env env, Napi::Value value) {
  return GetLiveScalarFunctionHolderFromExternal(env, value)->scalar_function;
}

// State

struct ScalarFunctionInternalState {
  std::shared_ptr<ManagedObjectReference> user_state_ref;

  void SetUserState(const std::shared_ptr<NapiRefReaper> &reaper, Napi::Object user_state) {
    user_state_ref = user_state.IsUndefined() ? nullptr : MakeManagedObjectReference(reaper, user_state);
  }
};

// State is local to a DuckDB worker thread, and DuckDB can destroy it on that
// thread. The managed reference routes its N-API cleanup back to the JS thread.
inline void DeleteScalarFunctionInternalState(ScalarFunctionInternalState *internal_state) {
  delete internal_state;
}

// Entry points handed to DuckDB

inline ScalarFunctionInternalExtraInfo *GetScalarFunctionInternalExtraInfoFromBindInfo(duckdb_bind_info bind_info) {
  return reinterpret_cast<ScalarFunctionInternalExtraInfo*>(duckdb_scalar_function_bind_get_extra_info(bind_info));
}

// Set for every scalar function, also one without a bind function.
inline void ScalarFunctionBindFunction(duckdb_bind_info info) {
  auto internal_bind_data = new ScalarFunctionInternalBindData { DuckDBConnectionScope::Current(), nullptr };
  duckdb_scalar_function_set_bind_data(info, internal_bind_data, reinterpret_cast<duckdb_delete_callback_t>(DeleteScalarFunctionInternalBindData));
  duckdb_scalar_function_set_bind_data_copy(info, reinterpret_cast<duckdb_copy_callback_t>(CopyScalarFunctionInternalBindData));
  GetScalarFunctionInternalExtraInfoFromBindInfo(info)->bind_callback.Invoke({info, internal_bind_data});
}

inline ScalarFunctionInternalExtraInfo *GetScalarFunctionInternalExtraInfoFromInitInfo(duckdb_init_info init_info) {
  return reinterpret_cast<ScalarFunctionInternalExtraInfo*>(duckdb_scalar_function_init_get_extra_info(init_info));
}

inline void ScalarFunctionInitFunction(duckdb_init_info info) {
  GetScalarFunctionInternalExtraInfoFromInitInfo(info)->init_callback.Invoke(info);
}

inline ScalarFunctionInternalExtraInfo *GetScalarFunctionInternalExtraInfoFromFunctionInfo(duckdb_function_info function_info) {
  return reinterpret_cast<ScalarFunctionInternalExtraInfo*>(duckdb_scalar_function_get_extra_info(function_info));
}

inline void ScalarFunctionMainFunction(duckdb_function_info info, duckdb_data_chunk input, duckdb_vector output) {
  auto internal_bind_data = reinterpret_cast<ScalarFunctionInternalBindData*>(duckdb_scalar_function_get_bind_data(info));
  // TRY(...) doesn't cover the bind and init callbacks, so only this one interrupts.
  GetScalarFunctionInternalExtraInfoFromFunctionInfo(info)->main_callback.Invoke({info, input, output}, internal_bind_data->interrupter.get());
}
