#pragma once

#include "napi_setup.h"
#include "duckdb.h"
#include "config_calls.h"
#include "connection_interrupter.h"
#include "finalizer_scope.h"
#include "type_tags.h"
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

// Externals

// Takes ownership of data, even if it throws: if the external can't be created,
// which happens when the env is stopping, the finalizer runs at once.
//
// The finalizer runs in a DuckDBFinalizerScope, so DuckDB work that it does can't
// call JS functions.
template<typename T, typename Finalizer>
Napi::External<T> CreateExternal(Napi::Env env, const napi_type_tag &type_tag, T *data, Finalizer finalizer) {
  auto scoped_finalizer = [finalizer](Napi::BasicEnv finalizer_env, T *finalizer_data) {
    DuckDBFinalizerScope finalizer_scope;
    finalizer(finalizer_env, finalizer_data);
  };
  Napi::External<T> external;
  try {
    external = Napi::External<T>::New(env, data, scoped_finalizer);
  } catch (const Napi::Error &) {
    scoped_finalizer(env, data);
    throw;
  }
  // If this throws, the external already owns data.
  external.TypeTag(&type_tag);
  return external;
}

// Some holders are owned by their external and also by the holders of the
// objects derived from them, so that a parent outlives its children even when
// all of their externals are collected together, and in whatever order their
// finalizers run. The external owns one shared_ptr; each child holder owns
// another. The finalizer only drops the external's shared_ptr, so it makes no
// N-API calls and is safe during env teardown and on any thread.
//
// The chain is file handle -> file system -> client context -> connection ->
// database. Explicitly closing or disconnecting a parent still takes effect at
// once, and closing a database also closes its open file handles first.
// Vectors likewise hold the owned data chunk they were taken from.
//
// Holder state is only read and written on the JS thread.

template<typename T>
inline void FinalizeSharedHolder(Napi::BasicEnv, std::shared_ptr<T> *shared_holder_ptr) {
  delete shared_holder_ptr;
}

template<typename T>
Napi::External<std::shared_ptr<T>> CreateExternalForSharedHolder(Napi::Env env, const napi_type_tag &type_tag, std::shared_ptr<T> holder) {
  return CreateExternal<std::shared_ptr<T>>(env, type_tag, new std::shared_ptr<T>(std::move(holder)), FinalizeSharedHolder<T>);
}

template<typename T>
T* GetDataFromExternal(Napi::Env env, const napi_type_tag &type_tag, Napi::Value value, const char *error_message) {
  auto external = value.As<Napi::External<T>>();
  if (!external.CheckTypeTag(&type_tag)) {
    throw Napi::Error::New(env, error_message);
  }
  return external.Data();
}

template<typename T>
const std::shared_ptr<T> &GetSharedHolderFromExternal(Napi::Env env, const napi_type_tag &type_tag, Napi::Value value, const char *error_message) {
  return *GetDataFromExternal<std::shared_ptr<T>>(env, type_tag, value, error_message);
}

// Callback scopes
//
// The info objects, data chunks and vectors passed to a callback are valid only
// while it runs. Each call makes one scope, shared with the externals it passes
// and with the vectors taken from them, and ends it when the JS callback returns
// or throws, or earlier if the call is stopped (see js_thread_calls.h). An external
// used after that throws. Both happen on the JS thread.
//
// Buffers read from those vectors need no guard: this addon builds without
// external buffers, so they are copies.

struct duckdb_callback_scope {
  bool ended = false;
};

// Ends its scope when destroyed, including when the callback throws.
class DuckDBCallbackScope {
public:
  explicit DuckDBCallbackScope(std::shared_ptr<duckdb_callback_scope> scope_in) : scope(std::move(scope_in)) {}
  ~DuckDBCallbackScope() {
    scope->ended = true;
  }
  DuckDBCallbackScope(const DuckDBCallbackScope &) = delete;
  DuckDBCallbackScope &operator=(const DuckDBCallbackScope &) = delete;

  const std::shared_ptr<duckdb_callback_scope> scope;
};

template<typename T>
struct duckdb_callback_handle_holder {
  T handle;
  std::shared_ptr<duckdb_callback_scope> scope;
};

template<typename T>
inline void FinalizeCallbackHandleHolder(Napi::BasicEnv, duckdb_callback_handle_holder<T> *holder_ptr) {
  delete holder_ptr;
}

template<typename T>
Napi::External<duckdb_callback_handle_holder<T>> CreateExternalForCallbackHandle(
  Napi::Env env,
  const napi_type_tag &type_tag,
  T handle,
  const std::shared_ptr<duckdb_callback_scope> &scope
) {
  return CreateExternal<duckdb_callback_handle_holder<T>>(env, type_tag,
    new duckdb_callback_handle_holder<T> { handle, scope }, FinalizeCallbackHandleHolder<T>);
}

template<typename T>
Napi::External<duckdb_callback_handle_holder<T>> CreateExternalForCallbackHandle(
  Napi::Env env,
  const napi_type_tag &type_tag,
  T handle,
  const DuckDBCallbackScope &callback_scope
) {
  return CreateExternalForCallbackHandle(env, type_tag, handle, callback_scope.scope);
}

template<typename T>
T GetCallbackInfoFromExternal(Napi::Env env, const napi_type_tag &type_tag, Napi::Value value, const char *error_message) {
  auto holder_ptr = GetDataFromExternal<duckdb_callback_handle_holder<T>>(env, type_tag, value, error_message);
  if (holder_ptr->scope->ended) {
    throw Napi::Error::New(env, "Callback info used after its callback returned");
  }
  return holder_ptr->handle;
}

inline void FinalizeAppender(Napi::BasicEnv, duckdb_appender appender) {
  if (appender) {
    duckdb_appender_destroy(&appender);
    appender = nullptr;
  }
}

inline Napi::External<_duckdb_appender> CreateExternalForAppender(Napi::Env env, duckdb_appender appender) {
  return CreateExternal<_duckdb_appender>(env, AppenderTypeTag, appender, FinalizeAppender);
}

inline duckdb_appender GetAppenderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_appender>(env, AppenderTypeTag, value, "Invalid appender argument");
}

struct duckdb_connection_holder;

struct duckdb_client_context_holder {
  duckdb_client_context client_context;
  // Null for a callback client context whose connection was not found.
  std::shared_ptr<duckdb_connection_holder> connection_holder;

  ~duckdb_client_context_holder() {
    duckdb_destroy_client_context(&client_context);
  }
};

inline Napi::External<std::shared_ptr<duckdb_client_context_holder>> CreateExternalForClientContext(
  Napi::Env env,
  duckdb_client_context client_context,
  std::shared_ptr<duckdb_connection_holder> connection_holder = nullptr
) {
  return CreateExternalForSharedHolder(env, ClientContextTypeTag, std::shared_ptr<duckdb_client_context_holder>(
    new duckdb_client_context_holder { client_context, std::move(connection_holder) }));
}

inline const std::shared_ptr<duckdb_client_context_holder> &GetClientContextHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetSharedHolderFromExternal<duckdb_client_context_holder>(env, ClientContextTypeTag, value, "Invalid client context argument");
}

// Throws once the client context's connection is disconnected.
inline const std::shared_ptr<duckdb_client_context_holder> &GetConnectedClientContextHolderFromExternal(Napi::Env env, Napi::Value value);

inline duckdb_client_context GetClientContextFromExternal(Napi::Env env, Napi::Value value) {
  return GetConnectedClientContextHolderFromExternal(env, value)->client_context;
}

// Only used on the JS thread. An open copies the calls, and makes them again on a
// native config of its own on a worker thread.
struct duckdb_config_holder {
  // Checks each option as it is set. Never used to open a database.
  NativeConfig native_config;
  // Every set_config call, in order. Setting custom_user_agent appends to it, so an
  // earlier call for the same option still counts. So does a call that failed: the
  // instance cache compares the options that were given, including refused ones.
  std::vector<duckdb_config_call> calls;
};

inline void FinalizeConfigHolder(Napi::BasicEnv, duckdb_config_holder *holder_ptr) {
  delete holder_ptr;
}

inline Napi::External<duckdb_config_holder> CreateExternalForConfig(Napi::Env env, std::unique_ptr<duckdb_config_holder> holder) {
  return CreateExternal<duckdb_config_holder>(env, ConfigTypeTag, holder.release(), FinalizeConfigHolder);
}

inline duckdb_config_holder *GetConfigHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_config_holder>(env, ConfigTypeTag, value, "Invalid config argument");
}

// Returns a copy of the config's set_config calls, or none if value is undefined.
inline std::vector<duckdb_config_call> GetConfigCallsFromValue(Napi::Env env, Napi::Value value) {
  if (value.IsUndefined()) {
    return {};
  }
  return GetConfigHolderFromExternal(env, value)->calls;
}

// Registering copies the option's fields into the database, so the handle is
// the caller's to keep or drop either way.
inline void FinalizeConfigOption(Napi::BasicEnv, duckdb_config_option option) {
  duckdb_destroy_config_option(&option);
}

inline Napi::External<_duckdb_config_option> CreateExternalForConfigOption(Napi::Env env, duckdb_config_option option) {
  return CreateExternal<_duckdb_config_option>(env, ConfigOptionTypeTag, option, FinalizeConfigOption);
}

inline duckdb_config_option GetConfigOptionFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_config_option>(env, ConfigOptionTypeTag, value, "Invalid config option argument");
}

struct duckdb_file_handle_holder;

// close_sync while a connect is in flight defers duckdb_close until the last
// such connect finishes.
struct duckdb_database_holder {
  // Null once closed.
  duckdb_database database;
  // Set by an explicit close, even while duckdb_close is deferred.
  bool closed = false;
  uint32_t connects_in_flight = 0;
  // File handles opened through this database and not yet destroyed, so that
  // closing the database can close them first. Each owns a chain of holders
  // leading back here, so none can outlive this holder.
  std::unordered_set<duckdb_file_handle_holder*> open_file_handles {};
  // Connections made through this database, by connection id, which DuckDB
  // never reuses within an instance.
  std::unordered_map<idx_t, std::weak_ptr<duckdb_connection_holder>> connections {};

  ~duckdb_database_holder() {
    // duckdb_close is a no-op if already closed
    duckdb_close(&database);
  }
};

// Marks the database closed, and closes it unless a connect is in flight.
inline void RequestDatabaseClose(duckdb_database_holder *database_holder_ptr) {
  database_holder_ptr->closed = true;
  if (database_holder_ptr->connects_in_flight == 0) {
    // duckdb_close is a no-op if already closed
    duckdb_close(&database_holder_ptr->database);
  }
}

inline void ReleaseDatabaseConnectInFlight(duckdb_database_holder *database_holder_ptr) {
  database_holder_ptr->connects_in_flight--;
  if (database_holder_ptr->closed && database_holder_ptr->connects_in_flight == 0) {
    duckdb_close(&database_holder_ptr->database);
  }
}

// disconnect_sync while a worker is using the connection defers
// duckdb_disconnect until the last such worker finishes. Each worker holds the
// holder, so it can't be destroyed under them either.
struct duckdb_connection_holder {
  // Null once disconnected; not yet null while duckdb_disconnect is deferred.
  duckdb_connection connection;
  idx_t connection_id;
  // Kept after an explicit disconnect, because the connection's children can
  // still depend on its database.
  std::shared_ptr<duckdb_database_holder> database_holder;
  // Set by an explicit disconnect, even while duckdb_disconnect is deferred.
  bool disconnected = false;
  uint32_t in_flight = 0;
  // Never null.
  const std::shared_ptr<DuckDBConnectionInterrupter> interrupter =
    std::make_shared<DuckDBConnectionInterrupter>(connection);

  void Disconnect() {
    interrupter->Disconnect();
    // duckdb_disconnect is a no-op if already disconnected
    duckdb_disconnect(&connection);
  }

  ~duckdb_connection_holder() {
    Disconnect();
    if (database_holder) {
      database_holder->connections.erase(connection_id);
    }
  }
};

// Null once disconnected, even while duckdb_disconnect is deferred.
inline duckdb_connection GetConnectionOfHolder(const duckdb_connection_holder &connection_holder) {
  return connection_holder.disconnected ? nullptr : connection_holder.connection;
}

// Marks the connection disconnected, and disconnects it unless a worker is
// using it.
inline void RequestDisconnect(duckdb_connection_holder *connection_holder_ptr) {
  connection_holder_ptr->disconnected = true;
  if (connection_holder_ptr->in_flight == 0) {
    connection_holder_ptr->Disconnect();
  }
}

inline void ReleaseConnectionInFlight(duckdb_connection_holder *connection_holder_ptr) {
  connection_holder_ptr->in_flight--;
  if (connection_holder_ptr->disconnected && connection_holder_ptr->in_flight == 0) {
    connection_holder_ptr->Disconnect();
  }
}

// Counts a worker as using a connection for as long as this exists. Created and
// destroyed on the JS thread.
class ConnectionInFlight {

public:

  // Does nothing if the connection was already disconnected. If that is still
  // deferred, this defers it further.
  explicit ConnectionInFlight(const std::weak_ptr<duckdb_connection_holder> &connection_holder_in)
    : connection_holder(connection_holder_in.lock()) {
    if (connection_holder && !connection_holder->connection) {
      connection_holder = nullptr;
    }
    if (connection_holder) {
      connection_holder->in_flight++;
    }
  }

  ~ConnectionInFlight() {
    if (connection_holder) {
      ReleaseConnectionInFlight(connection_holder.get());
    }
  }

  ConnectionInFlight(const ConnectionInFlight &) = delete;
  ConnectionInFlight &operator=(const ConnectionInFlight &) = delete;

  // Null if the connection was already disconnected. Called on any thread.
  std::shared_ptr<DuckDBConnectionInterrupter> Interrupter() const {
    return connection_holder ? connection_holder->interrupter : nullptr;
  }

private:

  std::shared_ptr<duckdb_connection_holder> connection_holder;

};

// internal_extra_info may be null.
template<typename InternalExtraInfo>
inline Napi::External<std::shared_ptr<duckdb_client_context_holder>> CreateExternalForCallbackClientContext(
  Napi::Env env,
  duckdb_client_context client_context,
  const InternalExtraInfo *internal_extra_info
) {
  return CreateExternalForClientContext(env, client_context,
    internal_extra_info ? internal_extra_info->database_record->FindConnectionHolder(client_context) : nullptr);
}

inline Napi::External<std::shared_ptr<duckdb_connection_holder>> CreateExternalForConnection(
  Napi::Env env,
  duckdb_connection connection,
  idx_t connection_id,
  std::shared_ptr<duckdb_database_holder> database_holder
) {
  auto database_holder_ptr = database_holder.get();
  auto connection_holder = std::shared_ptr<duckdb_connection_holder>(
    new duckdb_connection_holder { connection, connection_id, std::move(database_holder) });
  database_holder_ptr->connections[connection_id] = connection_holder;
  return CreateExternalForSharedHolder(env, ConnectionTypeTag, std::move(connection_holder));
}

// Unchecked for a callback client context whose connection was not found.
inline void CheckClientContextConnected(Napi::Env env, const duckdb_client_context_holder &client_context_holder) {
  auto &connection_holder = client_context_holder.connection_holder;
  if (connection_holder && connection_holder->disconnected) {
    throw Napi::Error::New(env, "Connection disconnected");
  }
}

inline const std::shared_ptr<duckdb_client_context_holder> &GetConnectedClientContextHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto &client_context_holder = GetClientContextHolderFromExternal(env, value);
  CheckClientContextConnected(env, *client_context_holder);
  return client_context_holder;
}

// Keeps the client context the catalog came from, and through it the database.
// Holds no catalog handle: catalog_get_entry looks the catalog up again by name
// (see "Lifetime assumptions").
struct duckdb_catalog_holder {
  std::string type_name;
  std::string name;
  std::shared_ptr<duckdb_client_context_holder> client_context_holder;
};

inline void FinalizeCatalogHolder(Napi::BasicEnv, duckdb_catalog_holder *catalog_holder_ptr) {
  delete catalog_holder_ptr;
}

inline Napi::External<duckdb_catalog_holder> CreateExternalForCatalog(
  Napi::Env env,
  std::string type_name,
  std::string name,
  std::shared_ptr<duckdb_client_context_holder> client_context_holder
) {
  return CreateExternal<duckdb_catalog_holder>(env, CatalogTypeTag,
    new duckdb_catalog_holder { std::move(type_name), std::move(name), std::move(client_context_holder) },
    FinalizeCatalogHolder);
}

inline duckdb_catalog_holder *GetCatalogHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_catalog_holder>(env, CatalogTypeTag, value, "Invalid catalog argument");
}

// Null for a callback client context whose connection was not found.
inline duckdb_database_holder *GetDatabaseHolderOfClientContext(const duckdb_client_context_holder &client_context_holder) {
  auto &connection_holder = client_context_holder.connection_holder;
  return connection_holder ? connection_holder->database_holder.get() : nullptr;
}

// Throws unless the catalog's database is the client context's. If either
// database is unknown, only the catalog's own client context passes.
inline void CheckCatalogMatchesClientContext(
  Napi::Env env,
  const duckdb_catalog_holder &catalog_holder,
  const std::shared_ptr<duckdb_client_context_holder> &client_context_holder
) {
  if (client_context_holder == catalog_holder.client_context_holder) {
    return;
  }
  auto catalog_database_holder_ptr = GetDatabaseHolderOfClientContext(*catalog_holder.client_context_holder);
  auto database_holder_ptr = GetDatabaseHolderOfClientContext(*client_context_holder);
  if (!catalog_database_holder_ptr || !database_holder_ptr) {
    throw Napi::Error::New(env,
      "Catalog's instance is unknown; use the client context the catalog came from");
  }
  if (database_holder_ptr != catalog_database_holder_ptr) {
    throw Napi::Error::New(env, "Catalog belongs to a different instance than the client context");
  }
}

// A copy of the entry's name and type, taken at lookup. Holds no entry handle
// (see "Lifetime assumptions").
struct duckdb_catalog_entry_holder {
  std::string name;
  duckdb_catalog_entry_type type;
};

inline void FinalizeCatalogEntryHolder(Napi::BasicEnv, duckdb_catalog_entry_holder *catalog_entry_holder_ptr) {
  delete catalog_entry_holder_ptr;
}

inline Napi::External<duckdb_catalog_entry_holder> CreateExternalForCatalogEntry(
  Napi::Env env,
  std::string name,
  duckdb_catalog_entry_type type
) {
  return CreateExternal<duckdb_catalog_entry_holder>(env, CatalogEntryTypeTag,
    new duckdb_catalog_entry_holder { std::move(name), type }, FinalizeCatalogEntryHolder);
}

inline duckdb_catalog_entry_holder *GetCatalogEntryHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_catalog_entry_holder>(
    env, CatalogEntryTypeTag, value, "Invalid catalog entry argument");
}

// The database a function was registered through, for finding the connection of
// a callback client context by its connection id. Kept in each family's internal
// extra info, which DuckDB shares with every registered copy of the function and
// may destroy on any thread, so the database is held weakly.
//
// Connection ids are unique only within an instance, so a function registered
// through more than one database records nothing.
struct duckdb_function_database_record {
  std::weak_ptr<duckdb_database_holder> database_holder;
  bool recorded = false;
  bool ambiguous = false;

  void Record(const std::shared_ptr<duckdb_database_holder> &database_holder_in) {
    if (ambiguous) {
      return;
    }
    if (!recorded) {
      database_holder = database_holder_in;
      recorded = true;
      return;
    }
    // Compares ownership, so an expired database still counts as different.
    if (database_holder.owner_before(database_holder_in) || database_holder_in.owner_before(database_holder)) {
      database_holder.reset();
      ambiguous = true;
    }
  }

  // Null if no connection can be found.
  std::shared_ptr<duckdb_connection_holder> FindConnectionHolder(duckdb_client_context client_context) const {
    auto database_holder_locked = database_holder.lock();
    if (!database_holder_locked) {
      return nullptr;
    }
    auto it = database_holder_locked->connections.find(duckdb_client_context_get_connection_id(client_context));
    if (it == database_holder_locked->connections.end()) {
      return nullptr;
    }
    return it->second.lock();
  }
};

inline const std::shared_ptr<duckdb_connection_holder> &GetConnectionHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetSharedHolderFromExternal<duckdb_connection_holder>(env, ConnectionTypeTag, value, "Invalid connection argument");
}

inline duckdb_connection GetConnectionFromExternal(Napi::Env env, Napi::Value value) {
  return GetConnectionOfHolder(*GetConnectionHolderFromExternal(env, value));
}

inline Napi::External<std::shared_ptr<duckdb_database_holder>> CreateExternalForDatabase(Napi::Env env, duckdb_database database) {
  return CreateExternalForSharedHolder(env, DatabaseTypeTag, std::shared_ptr<duckdb_database_holder>(
    new duckdb_database_holder { database }));
}

inline const std::shared_ptr<duckdb_database_holder> &GetDatabaseHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetSharedHolderFromExternal<duckdb_database_holder>(env, DatabaseTypeTag, value, "Invalid database argument");
}

// Null once closed, even while duckdb_close is deferred.
inline duckdb_database GetDatabaseFromExternal(Napi::Env env, Napi::Value value) {
  auto &database_holder = GetDatabaseHolderFromExternal(env, value);
  return database_holder->closed ? nullptr : database_holder->database;
}

// A data chunk, owned by its external or passed to a callback. An owned chunk
// is shared with the vectors taken from it, which keep it alive.
struct duckdb_data_chunk_holder {
  duckdb_data_chunk chunk;
  bool owned;
  // The rows every vector of the chunk is known to hold. See "Vector bound
  // assumptions" below.
  idx_t row_capacity;
  // The rows they hold after data_chunk_reset, which becomes row_capacity.
  idx_t reset_row_capacity;
  // Null unless passed to a callback.
  std::shared_ptr<duckdb_callback_scope> scope;
  // A callback's input, which data_chunk_reset refuses: DuckDB's reset drops
  // the buffers of columns that only reference other data.
  bool input = false;

  ~duckdb_data_chunk_holder() {
    if (owned) {
      duckdb_destroy_data_chunk(&chunk);
    }
  }
};

inline Napi::External<std::shared_ptr<duckdb_data_chunk_holder>> CreateExternalForDataChunk(
  Napi::Env env,
  duckdb_data_chunk chunk,
  idx_t row_capacity,
  idx_t reset_row_capacity
) {
  return CreateExternalForSharedHolder(env, DataChunkTypeTag, std::shared_ptr<duckdb_data_chunk_holder>(
    new duckdb_data_chunk_holder { chunk, true, row_capacity, reset_row_capacity, nullptr, false }));
}

// A chunk created by this addon, which holds duckdb_vector_size() rows.
inline Napi::External<std::shared_ptr<duckdb_data_chunk_holder>> CreateExternalForCreatedDataChunk(Napi::Env env, duckdb_data_chunk chunk) {
  return CreateExternalForDataChunk(env, chunk, duckdb_vector_size(), duckdb_vector_size());
}

// A chunk of a materialized result, whose vectors are known to hold only its
// rows, and duckdb_vector_size() rows after a reset.
inline Napi::External<std::shared_ptr<duckdb_data_chunk_holder>> CreateExternalForMaterializedDataChunk(
  Napi::Env env,
  duckdb_data_chunk chunk
) {
  return CreateExternalForDataChunk(env, chunk, duckdb_data_chunk_get_size(chunk), duckdb_vector_size());
}

// A chunk of a streaming result, whose vectors hold only its rows, even after
// a reset: DuckDB allocates no more.
inline Napi::External<std::shared_ptr<duckdb_data_chunk_holder>> CreateExternalForStreamedDataChunk(
  Napi::Env env,
  duckdb_data_chunk chunk
) {
  auto row_count = duckdb_data_chunk_get_size(chunk);
  return CreateExternalForDataChunk(env, chunk, row_count, row_count);
}

inline Napi::External<std::shared_ptr<duckdb_data_chunk_holder>> CreateExternalForCallbackDataChunk(
  Napi::Env env,
  duckdb_data_chunk chunk,
  idx_t row_capacity,
  bool input,
  const DuckDBCallbackScope &callback_scope
) {
  return CreateExternalForSharedHolder(env, CallbackDataChunkTypeTag, std::shared_ptr<duckdb_data_chunk_holder>(
    new duckdb_data_chunk_holder { chunk, false, row_capacity, row_capacity, callback_scope.scope, input }));
}

// Throws if the chunk was passed to a callback that has returned.
inline const std::shared_ptr<duckdb_data_chunk_holder> &GetDataChunkHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto external = value.As<Napi::External<std::shared_ptr<duckdb_data_chunk_holder>>>();
  if (!external.CheckTypeTag(&DataChunkTypeTag) && !external.CheckTypeTag(&CallbackDataChunkTypeTag)) {
    throw Napi::Error::New(env, "Invalid data chunk argument");
  }
  auto &data_chunk_holder = *external.Data();
  if (data_chunk_holder->scope && data_chunk_holder->scope->ended) {
    throw Napi::Error::New(env, "Data chunk used after its callback returned");
  }
  return data_chunk_holder;
}

inline duckdb_data_chunk GetDataChunkFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataChunkHolderFromExternal(env, value)->chunk;
}

inline void FinalizeExtractedStatements(Napi::BasicEnv, duckdb_extracted_statements extracted_statements) {
  if (extracted_statements) {
    duckdb_destroy_extracted(&extracted_statements);
    extracted_statements = nullptr;
  }
}

inline Napi::External<_duckdb_extracted_statements> CreateExternalForExtractedStatements(Napi::Env env, duckdb_extracted_statements extracted_statements) {
  return CreateExternal<_duckdb_extracted_statements>(env, ExtractedStatementsTypeTag, extracted_statements, FinalizeExtractedStatements);
}

inline duckdb_extracted_statements GetExtractedStatementsFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_extracted_statements>(env, ExtractedStatementsTypeTag, value, "Invalid extracted statements argument");
}

struct duckdb_file_system_holder {
  duckdb_file_system file_system;
  std::shared_ptr<duckdb_client_context_holder> client_context_holder;

  ~duckdb_file_system_holder() {
    duckdb_destroy_file_system(&file_system);
  }
};

// A file handle can be closed explicitly, after which it must not reach duckdb
// again: not every file handle implementation tolerates being used after Close.
// So an explicit close also destroys it, and file_handle is null from then on.
//
// An open handle keeps its file system, client context, connection and database
// alive, so it can be used, and is finalized, before any of them are. Closing
// its database explicitly closes it first.
//
// A handle opened through a client context without a connection is not closed
// with its database.
struct duckdb_file_handle_holder {
  duckdb_file_handle file_handle;
  // Released once the handle is destroyed.
  std::shared_ptr<duckdb_file_system_holder> file_system_holder;
  // Owned through file_system_holder; null if the client context has no
  // connection.
  duckdb_database_holder *database_holder;
};

// Null if the file system's client context has no connection.
inline duckdb_database_holder *GetDatabaseHolderOfFileSystem(const std::shared_ptr<duckdb_file_system_holder> &file_system_holder) {
  return GetDatabaseHolderOfClientContext(*file_system_holder->client_context_holder);
}

inline void DestroyFileHandleOfHolder(duckdb_file_handle_holder *file_handle_holder_ptr) {
  if (file_handle_holder_ptr->database_holder) {
    file_handle_holder_ptr->database_holder->open_file_handles.erase(file_handle_holder_ptr);
    file_handle_holder_ptr->database_holder = nullptr;
  }
  if (file_handle_holder_ptr->file_handle) {
    // Every caller has already closed the handle through duckdb_file_handle_close.
    // duckdb_destroy_file_handle closes it again, which does nothing for a closed
    // local file.
    duckdb_destroy_file_handle(&file_handle_holder_ptr->file_handle);
    file_handle_holder_ptr->file_handle = nullptr;
  }
  file_handle_holder_ptr->file_system_holder.reset();
}

inline void FinalizeFileHandleHolder(Napi::BasicEnv, duckdb_file_handle_holder *file_handle_holder_ptr) {
  if (file_handle_holder_ptr->file_handle) {
    // Nothing can be reported from here, so a failure to close is dropped.
    duckdb_file_handle_close(file_handle_holder_ptr->file_handle);
    DestroyFileHandleOfHolder(file_handle_holder_ptr);
  }
  delete file_handle_holder_ptr;
}

inline Napi::External<duckdb_file_handle_holder> CreateExternalForFileHandle(
  Napi::Env env,
  duckdb_file_handle file_handle,
  std::shared_ptr<duckdb_file_system_holder> file_system_holder
) {
  auto database_holder_ptr = GetDatabaseHolderOfFileSystem(file_system_holder);
  auto file_handle_holder_ptr = new duckdb_file_handle_holder { file_handle, std::move(file_system_holder), database_holder_ptr };
  if (database_holder_ptr) {
    database_holder_ptr->open_file_handles.insert(file_handle_holder_ptr);
  }
  return CreateExternal<duckdb_file_handle_holder>(env, FileHandleTypeTag, file_handle_holder_ptr, FinalizeFileHandleHolder);
}

// Closes and destroys every file handle still open through the database, and
// returns the error of the first that fails to close, or null. Each is
// destroyed whether or not its close succeeds.
inline duckdb_error_data CloseFileHandlesOfDatabase(duckdb_database_holder *database_holder_ptr) {
  duckdb_error_data first_error = nullptr;
  // Destroying a handle removes it from the set, so iterate over a copy.
  auto file_handle_holders = database_holder_ptr->open_file_handles;
  for (auto file_handle_holder_ptr : file_handle_holders) {
    auto file_handle = file_handle_holder_ptr->file_handle;
    if (duckdb_file_handle_close(file_handle) && !first_error) {
      first_error = duckdb_file_handle_error_data(file_handle);
    }
    DestroyFileHandleOfHolder(file_handle_holder_ptr);
  }
  return first_error;
}

inline duckdb_file_handle_holder *GetFileHandleHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_file_handle_holder>(env, FileHandleTypeTag, value, "Invalid file handle argument");
}

// Throws if the file handle has been closed.
inline duckdb_file_handle GetFileHandleFromExternal(Napi::Env env, Napi::Value value) {
  auto file_handle_holder_ptr = GetFileHandleHolderFromExternal(env, value);
  if (!file_handle_holder_ptr->file_handle) {
    throw Napi::Error::New(env, "File handle closed");
  }
  return file_handle_holder_ptr->file_handle;
}

inline void FinalizeFileOpenOptions(Napi::BasicEnv, duckdb_file_open_options options) {
  duckdb_destroy_file_open_options(&options);
}

inline Napi::External<_duckdb_file_open_options> CreateExternalForFileOpenOptions(Napi::Env env, duckdb_file_open_options options) {
  return CreateExternal<_duckdb_file_open_options>(env, FileOpenOptionsTypeTag, options, FinalizeFileOpenOptions);
}

inline duckdb_file_open_options GetFileOpenOptionsFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_file_open_options>(env, FileOpenOptionsTypeTag, value, "Invalid file open options argument");
}

inline Napi::External<std::shared_ptr<duckdb_file_system_holder>> CreateExternalForFileSystem(
  Napi::Env env,
  duckdb_file_system file_system,
  std::shared_ptr<duckdb_client_context_holder> client_context_holder
) {
  return CreateExternalForSharedHolder(env, FileSystemTypeTag, std::shared_ptr<duckdb_file_system_holder>(
    new duckdb_file_system_holder { file_system, std::move(client_context_holder) }));
}

inline const std::shared_ptr<duckdb_file_system_holder> &GetFileSystemHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetSharedHolderFromExternal<duckdb_file_system_holder>(env, FileSystemTypeTag, value, "Invalid file system argument");
}

inline duckdb_file_system GetFileSystemFromExternal(Napi::Env env, Napi::Value value) {
  return GetFileSystemHolderFromExternal(env, value)->file_system;
}

inline void FinalizeInstanceCache(Napi::BasicEnv, duckdb_instance_cache instance_cache) {
  duckdb_destroy_instance_cache(&instance_cache);
}

inline Napi::External<_duckdb_instance_cache> CreateExternalForInstanceCache(Napi::Env env, duckdb_instance_cache instance_cache) {
  return CreateExternal<_duckdb_instance_cache>(env, InstanceCacheTypeTag, instance_cache, FinalizeInstanceCache);
}

inline duckdb_instance_cache GetInstanceCacheFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_instance_cache>(env, InstanceCacheTypeTag, value, "Invalid instance cache argument");
}

inline void FinalizeLogicalType(Napi::BasicEnv, duckdb_logical_type logical_type) {
  duckdb_destroy_logical_type(&logical_type);
}

inline Napi::External<_duckdb_logical_type> CreateExternalForLogicalType(Napi::Env env, duckdb_logical_type logical_type) {
  return CreateExternal<_duckdb_logical_type>(env, LogicalTypeTypeTag, logical_type, FinalizeLogicalType);
}

// Throws if the type is null, which is how DuckDB reports that it refused to
// create a type, or that an accessor was given the wrong kind of type.
inline Napi::External<_duckdb_logical_type> CreateExternalForNonNullLogicalType(
  Napi::Env env,
  duckdb_logical_type logical_type,
  const std::string &failure_message
) {
  if (!logical_type) {
    throw Napi::Error::New(env, failure_message);
  }
  return CreateExternalForLogicalType(env, logical_type);
}

inline duckdb_logical_type GetLogicalTypeFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_logical_type>(env, LogicalTypeTypeTag, value, "Invalid logical type argument");
}

// A pending result can be destroyed explicitly while execute_pending is still
// using it on a worker thread. The worker counts itself in in_flight; an explicit
// destroy then only sets destroy_requested, and the last worker to finish
// destroys it. executed is set when execute_pending is called, and never
// cleared: DuckDB allows one execute, whether or not it succeeds. These fields
// are only touched on the JS thread.
struct duckdb_pending_result_holder {
  duckdb_pending_result pending_result;
  uint32_t in_flight;
  bool destroy_requested;
  bool executed;
  // The connection that runs it.
  const std::weak_ptr<duckdb_connection_holder> connection_holder;
};

inline void DestroyPendingResultOfHolder(duckdb_pending_result_holder *pending_result_holder_ptr) {
  // duckdb_destroy_pending is a no-op if already destroyed
  duckdb_destroy_pending(&pending_result_holder_ptr->pending_result);
}

inline void RequestPendingResultDestroy(duckdb_pending_result_holder *pending_result_holder_ptr) {
  pending_result_holder_ptr->destroy_requested = true;
  if (pending_result_holder_ptr->in_flight == 0) {
    DestroyPendingResultOfHolder(pending_result_holder_ptr);
  }
}

inline void ReleasePendingResultInFlight(duckdb_pending_result_holder *pending_result_holder_ptr) {
  pending_result_holder_ptr->in_flight--;
  if (pending_result_holder_ptr->destroy_requested && pending_result_holder_ptr->in_flight == 0) {
    DestroyPendingResultOfHolder(pending_result_holder_ptr);
  }
}

inline void FinalizePendingResultHolder(Napi::BasicEnv, duckdb_pending_result_holder *pending_result_holder_ptr) {
  // A worker's reference keeps the external alive, so this only runs with a
  // worker in flight when the env tears down. The worker may still be using
  // the pending result on its thread, so leak it rather than destroy it.
  if (pending_result_holder_ptr->in_flight > 0) {
    return;
  }
  DestroyPendingResultOfHolder(pending_result_holder_ptr);
  delete pending_result_holder_ptr;
}

inline Napi::External<duckdb_pending_result_holder> CreateExternalForPendingResult(Napi::Env env, duckdb_pending_result pending_result, const std::weak_ptr<duckdb_connection_holder> &connection_holder) {
  auto pending_result_holder_ptr = new duckdb_pending_result_holder { pending_result, 0, false, false, connection_holder };
  return CreateExternal<duckdb_pending_result_holder>(env, PendingResultTypeTag, pending_result_holder_ptr, FinalizePendingResultHolder);
}

inline duckdb_pending_result_holder *GetPendingResultHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_pending_result_holder>(env, PendingResultTypeTag, value, "Invalid pending result argument");
}

// Throws if the pending result has been destroyed, or its destroy requested,
// then if execute_pending has been called.
inline duckdb_pending_result GetPendingResultFromExternal(Napi::Env env, Napi::Value value) {
  auto pending_result_holder_ptr = GetPendingResultHolderFromExternal(env, value);
  if (pending_result_holder_ptr->destroy_requested) {
    throw Napi::Error::New(env, "Pending result destroyed");
  }
  if (pending_result_holder_ptr->executed) {
    throw Napi::Error::New(env, "Pending result already executed");
  }
  return pending_result_holder_ptr->pending_result;
}

// A prepared statement can be destroyed explicitly while execute_prepared is
// still using it on a worker thread. The worker counts itself in in_flight; an
// explicit destroy then only sets destroy_requested, and the last worker to
// finish destroys it. Both fields are only touched on the JS thread.
struct duckdb_prepared_statement_holder {
  duckdb_prepared_statement prepared;
  uint32_t in_flight;
  bool destroy_requested;
  // The connection it was prepared on, which also runs it.
  const std::weak_ptr<duckdb_connection_holder> connection_holder;
};

inline void RequestPreparedStatementDestroy(duckdb_prepared_statement_holder *prepared_statement_holder_ptr) {
  prepared_statement_holder_ptr->destroy_requested = true;
  if (prepared_statement_holder_ptr->in_flight == 0) {
    // duckdb_destroy_prepare is a no-op if already destroyed
    duckdb_destroy_prepare(&prepared_statement_holder_ptr->prepared);
  }
}

inline void ReleasePreparedStatementInFlight(duckdb_prepared_statement_holder *prepared_statement_holder_ptr) {
  prepared_statement_holder_ptr->in_flight--;
  if (prepared_statement_holder_ptr->destroy_requested && prepared_statement_holder_ptr->in_flight == 0) {
    duckdb_destroy_prepare(&prepared_statement_holder_ptr->prepared);
  }
}

inline void FinalizePreparedStatementHolder(Napi::BasicEnv, duckdb_prepared_statement_holder *prepared_statement_holder_ptr) {
  // A worker's reference keeps the external alive, so this only runs with a
  // worker in flight when the env tears down. The worker may still be using
  // the prepared statement on its thread, so leak it rather than destroy it.
  if (prepared_statement_holder_ptr->in_flight > 0) {
    return;
  }
  // duckdb_destroy_prepare is a no-op if already destroyed
  duckdb_destroy_prepare(&prepared_statement_holder_ptr->prepared);
  delete prepared_statement_holder_ptr;
}

inline Napi::External<duckdb_prepared_statement_holder> CreateExternalForPreparedStatement(Napi::Env env, duckdb_prepared_statement prepared_statement, const std::weak_ptr<duckdb_connection_holder> &connection_holder) {
  auto prepared_statement_holder_ptr = new duckdb_prepared_statement_holder { prepared_statement, 0, false, connection_holder };
  return CreateExternal<duckdb_prepared_statement_holder>(env, PreparedStatementTypeTag, prepared_statement_holder_ptr, FinalizePreparedStatementHolder);
}

inline duckdb_prepared_statement_holder *GetPreparedStatementHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_prepared_statement_holder>(env, PreparedStatementTypeTag, value, "Invalid prepared statement argument");
}

// Throws if the prepared statement has been destroyed, or its destroy requested.
inline duckdb_prepared_statement_holder *GetLivePreparedStatementHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto prepared_statement_holder_ptr = GetPreparedStatementHolderFromExternal(env, value);
  if (prepared_statement_holder_ptr->destroy_requested) {
    throw Napi::Error::New(env, "Prepared statement destroyed");
  }
  return prepared_statement_holder_ptr;
}

// Throws if destroyed, like the above.
inline duckdb_prepared_statement GetPreparedStatementFromExternal(Napi::Env env, Napi::Value value) {
  return GetLivePreparedStatementHolderFromExternal(env, value)->prepared;
}

// For bindings that change the bound values, which an execute in flight reads
// on its worker thread. Throws if destroyed, like the above, then if executing.
inline duckdb_prepared_statement GetPreparedStatementToBindFromExternal(Napi::Env env, Napi::Value value) {
  auto prepared_statement_holder_ptr = GetLivePreparedStatementHolderFromExternal(env, value);
  if (prepared_statement_holder_ptr->in_flight > 0) {
    throw Napi::Error::New(env, "Prepared statement is executing");
  }
  return prepared_statement_holder_ptr->prepared;
}

// A result can be destroyed explicitly while fetch_chunk is still using it on a
// worker thread. The worker counts itself in in_flight; an explicit destroy then
// only sets destroy_requested, and the last worker to finish destroys it. Both
// fields are only touched on the JS thread.
struct duckdb_result_holder {
  // malloc'd in QueryWorker, ExecutePreparedWorker, ExecutePreparedStreamingWorker,
  // or ExecutePendingWorker; null once destroyed.
  duckdb_result *result_ptr;
  uint32_t in_flight;
  bool destroy_requested;
};

inline void DestroyResultOfHolder(duckdb_result_holder *result_holder_ptr) {
  if (result_holder_ptr->result_ptr) {
    duckdb_destroy_result(result_holder_ptr->result_ptr);
    duckdb_free(result_holder_ptr->result_ptr);
    result_holder_ptr->result_ptr = nullptr;
  }
}

inline void RequestResultDestroy(duckdb_result_holder *result_holder_ptr) {
  result_holder_ptr->destroy_requested = true;
  if (result_holder_ptr->in_flight == 0) {
    DestroyResultOfHolder(result_holder_ptr);
  }
}

inline void ReleaseResultInFlight(duckdb_result_holder *result_holder_ptr) {
  result_holder_ptr->in_flight--;
  if (result_holder_ptr->destroy_requested && result_holder_ptr->in_flight == 0) {
    DestroyResultOfHolder(result_holder_ptr);
  }
}

inline void FinalizeResultHolder(Napi::BasicEnv, duckdb_result_holder *result_holder_ptr) {
  // A worker's reference keeps the external alive, so this only runs with a
  // worker in flight when the env tears down. The worker may still be using
  // the result on its thread, so leak it rather than destroy it.
  if (result_holder_ptr->in_flight > 0) {
    return;
  }
  DestroyResultOfHolder(result_holder_ptr);
  delete result_holder_ptr;
}

inline Napi::External<duckdb_result_holder> CreateExternalForResult(Napi::Env env, duckdb_result *result_ptr) {
  auto result_holder_ptr = new duckdb_result_holder { result_ptr, 0, false };
  return CreateExternal<duckdb_result_holder>(env, ResultTypeTag, result_holder_ptr, FinalizeResultHolder);
}

inline duckdb_result_holder *GetResultHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_result_holder>(env, ResultTypeTag, value, "Invalid result argument");
}

// Throws if the result has been destroyed, or its destroy requested.
inline duckdb_result *GetResultFromExternal(Napi::Env env, Napi::Value value) {
  auto result_holder_ptr = GetResultHolderFromExternal(env, value);
  if (result_holder_ptr->destroy_requested) {
    throw Napi::Error::New(env, "Result destroyed");
  }
  return result_holder_ptr->result_ptr;
}

inline void FinalizeValue(Napi::BasicEnv, duckdb_value value) {
  if (value) {
    duckdb_destroy_value(&value);
    value = nullptr;
  }
}

inline Napi::External<_duckdb_value> CreateExternalForValue(Napi::Env env, duckdb_value value) {
  return CreateExternal<_duckdb_value>(env, ValueTypeTag, value, FinalizeValue);
}

inline duckdb_value GetValueFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_value>(env, ValueTypeTag, value, "Invalid value argument");
}

// Vectors
//
// The C API can't report a vector's capacity, so each vector external records
// the rows its vector is known to hold, and the raw data functions check
// against that.
//
// Vector bound assumptions
//
// The bounds the externals record rest on what follows. If one stops holding,
// a [safe] one makes a legitimate call throw; a [silent] one can let a call
// read or write out of bounds, or use freed memory.
// [C API]: documented in duckdb.h. [internal]: DuckDB internals (as of 2.0.1),
// rechecked on each DuckDB upgrade (see the root README).
//
// Row capacity, set in CreateExternalFor*DataChunk and CreateExternalFor*Vector:
// - [safe] A chunk DuckDB filled (fetch_chunk, result_get_chunk, scalar
//   function input, copy sink input) holds at least its size.
// - [silent, C API] create_data_chunk and a table function's output chunk hold
//   duckdb_vector_size() rows; create_vector holds its capacity; a scalar
//   function's output holds its input's rows.
// - [silent, C API] GetElementWidth, the validity layout (a bit per row, in
//   64-bit words) and duckdb_string_t match duckdb.h.
//
// Sizes, in CheckVectorSize:
// - [silent, internal] DuckDB doesn't check a new vector's rows times array
//   sizes times row width for overflow. A row's data takes at most
//   MaxElementWidth bytes (GetTypeIdSize).
// - [silent, internal] A new LIST's child holds duckdb_vector_size() rows
//   (VectorListBuffer), or in a chunk as many as the LIST (VectorCacheEntry).
// - [silent, internal] The chunks DuckDB creates have room for at most
//   duckdb_vector_size() rows.
// - [silent, internal] Growing a LIST can't overflow: each level refuses more
//   than 2^37 rows or bytes (MAX_VECTOR_SIZE).
//
// Children, in CreateExternalForChildVector and GetVectorRowCapacity:
// - [silent, internal] A struct child holds its parent's rows; an array child
//   holds its parent's rows times the array size.
// - [silent, internal] A list child holds list_vector_get_size(parent) rows:
//   list_vector_set_size reserves before growing (ListVector::SetListSize).
//
// vector_reference_value:
// - [silent, internal] It points the vector at one row of new memory and frees
//   the vectors taken from it. So it takes only create_vector vectors and
//   values of a matching layout; the vector then holds one row, and the
//   vectors taken from it fail their generation check.
//
// data_chunk_reset:
// - [silent, internal] It reinstalls each column's cached buffers into the
//   same vectors, so vectors and children taken before it stay valid, within
//   their old bounds.
// - [silent, internal] It restores the capacity the chunk was built with
//   (reset_row_capacity): duckdb_vector_size() rows for created chunks, table
//   function output and chunks of a materialized result; a streamed chunk's
//   own rows (BufferedData::CopyForBuffering). The string zeroing after a
//   reset covers that many rows.
// - [silent, internal] Every column of those chunks has a vector cache. A
//   column without one loses its buffer, which is why a callback's input chunk
//   refuses resets.
//
// Lifetime:
// - [silent, internal] A chunk from fetch_chunk or result_get_chunk holds a
//   copy of its data, so it can outlive destroy_result_sync.

// Lifetime assumptions
//
// Tagged as above.
// - [silent, internal] A ClientContext holds a shared_ptr to its
//   DatabaseInstance, and duckdb_close only drops the database wrapper's
//   reference. So CheckClientContextConnected lets catalog lookups through
//   after close_sync while the connection is open.
// - [silent, internal] A catalog handle holds a Catalog reference, which
//   DETACH frees; a lookup by name pins the database for the lookup context's
//   transaction (MetaTransaction::UseDatabase). So catalog_get_entry looks the
//   catalog up again by name and uses that handle only within the call.
// - [silent, internal] A catalog entry handle holds a CatalogEntry reference,
//   which a committed DROP, ALTER or DETACH frees once the lookup's transaction
//   has ended. So catalog_get_entry copies the entry's name and type and
//   destroys the handle at once; the only C API entry accessors (2.0.1) are
//   name and type. A future accessor that needs the live entry needs its own
//   design.

// Shared by a vector from create_vector and the vectors taken from it, which
// keep it alive.
struct duckdb_owned_vector {
  duckdb_vector vector;
  // Bumped by vector_reference_value, which frees the vectors taken from it.
  uint64_t generation = 0;

  ~duckdb_owned_vector() {
    duckdb_destroy_vector(&vector);
  }
};

struct duckdb_vector_holder {
  duckdb_vector vector;
  // Bytes per row of the vector's own data; zero for types without any.
  idx_t element_width;
  bool is_string;
  // LIST or MAP, which is stored as a list.
  bool is_list;
  bool is_array;
  // Zero unless the vector is an ARRAY. An ARRAY's size can be zero too.
  idx_t array_size;
  // Zero unless the vector is stored as a struct (STRUCT, UNION, VARIANT).
  idx_t struct_child_count;
  // The vector holds row_capacity rows, or, if list_parent is set,
  // list_vector_get_size(list_parent) * row_capacity rows.
  idx_t row_capacity;
  duckdb_vector list_parent;
  // Set for a vector from create_vector and the vectors taken from it.
  std::shared_ptr<duckdb_owned_vector> owner;
  uint64_t owner_generation;
  // Set for a vector from an owned chunk and the vectors taken from it.
  std::shared_ptr<duckdb_data_chunk_holder> chunk;
  // Null unless the vector came from a callback.
  std::shared_ptr<duckdb_callback_scope> scope;
};

inline uint64_t SaturatingMultiply(uint64_t a, uint64_t b) {
  if (a != 0 && b > UINT64_MAX / a) {
    return UINT64_MAX;
  }
  return a * b;
}

// Zero for types whose data is in child vectors, or that a vector doesn't hold.
inline idx_t GetElementWidth(duckdb_type type_id, duckdb_logical_type logical_type) {
  switch (type_id) {
    case DUCKDB_TYPE_BOOLEAN:
    case DUCKDB_TYPE_TINYINT:
    case DUCKDB_TYPE_UTINYINT:
      return 1;
    case DUCKDB_TYPE_SMALLINT:
    case DUCKDB_TYPE_USMALLINT:
      return 2;
    case DUCKDB_TYPE_INTEGER:
    case DUCKDB_TYPE_UINTEGER:
    case DUCKDB_TYPE_FLOAT:
    case DUCKDB_TYPE_DATE:
    // Stored as INTEGER
    case DUCKDB_TYPE_SQLNULL:
      return 4;
    case DUCKDB_TYPE_BIGINT:
    case DUCKDB_TYPE_UBIGINT:
    case DUCKDB_TYPE_DOUBLE:
    case DUCKDB_TYPE_TIMESTAMP:
    case DUCKDB_TYPE_TIMESTAMP_S:
    case DUCKDB_TYPE_TIMESTAMP_MS:
    case DUCKDB_TYPE_TIMESTAMP_NS:
    case DUCKDB_TYPE_TIMESTAMP_TZ:
    case DUCKDB_TYPE_TIMESTAMP_TZ_NS:
    case DUCKDB_TYPE_TIME:
    case DUCKDB_TYPE_TIME_NS:
    case DUCKDB_TYPE_TIME_TZ:
      return 8;
    case DUCKDB_TYPE_INTERVAL:
    case DUCKDB_TYPE_HUGEINT:
    case DUCKDB_TYPE_UHUGEINT:
    case DUCKDB_TYPE_UUID:
    // list_entry_t: offset and length
    case DUCKDB_TYPE_LIST:
    case DUCKDB_TYPE_MAP:
    // string_t
    case DUCKDB_TYPE_VARCHAR:
    case DUCKDB_TYPE_BLOB:
    case DUCKDB_TYPE_BIT:
    case DUCKDB_TYPE_BIGNUM:
    case DUCKDB_TYPE_GEOMETRY:
      return 16;
    case DUCKDB_TYPE_DECIMAL:
      return GetElementWidth(duckdb_decimal_internal_type(logical_type), nullptr);
    case DUCKDB_TYPE_ENUM:
      return GetElementWidth(duckdb_enum_internal_type(logical_type), nullptr);
    default:
      return 0;
  }
}

inline bool IsStringType(duckdb_type type_id) {
  switch (type_id) {
    case DUCKDB_TYPE_VARCHAR:
    case DUCKDB_TYPE_BLOB:
    case DUCKDB_TYPE_BIT:
    case DUCKDB_TYPE_BIGNUM:
    case DUCKDB_TYPE_GEOMETRY:
      return true;
    default:
      return false;
  }
}

// Destroys a logical type the C API handed over.
class OwnedLogicalType {
public:
  explicit OwnedLogicalType(duckdb_logical_type type) : type(type) {}
  ~OwnedLogicalType() {
    duckdb_destroy_logical_type(&type);
  }
  OwnedLogicalType(const OwnedLogicalType &) = delete;
  OwnedLogicalType &operator=(const OwnedLogicalType &) = delete;

  duckdb_logical_type type;
};

// Whether values of the two types are laid out the same in a vector. Names
// (of struct fields, union members, enum values) don't matter.
inline bool LayoutsMatch(duckdb_logical_type a, duckdb_logical_type b) {
  auto type_id = duckdb_get_type_id(a);
  if (type_id != duckdb_get_type_id(b)) {
    return false;
  }
  switch (type_id) {
    case DUCKDB_TYPE_DECIMAL:
      return duckdb_decimal_internal_type(a) == duckdb_decimal_internal_type(b);
    case DUCKDB_TYPE_ENUM:
      return duckdb_enum_internal_type(a) == duckdb_enum_internal_type(b);
    case DUCKDB_TYPE_LIST:
      return LayoutsMatch(OwnedLogicalType(duckdb_list_type_child_type(a)).type,
        OwnedLogicalType(duckdb_list_type_child_type(b)).type);
    case DUCKDB_TYPE_MAP:
      return LayoutsMatch(OwnedLogicalType(duckdb_map_type_key_type(a)).type,
          OwnedLogicalType(duckdb_map_type_key_type(b)).type)
        && LayoutsMatch(OwnedLogicalType(duckdb_map_type_value_type(a)).type,
          OwnedLogicalType(duckdb_map_type_value_type(b)).type);
    case DUCKDB_TYPE_ARRAY:
      return duckdb_array_type_array_size(a) == duckdb_array_type_array_size(b)
        && LayoutsMatch(OwnedLogicalType(duckdb_array_type_child_type(a)).type,
          OwnedLogicalType(duckdb_array_type_child_type(b)).type);
    case DUCKDB_TYPE_STRUCT: {
      auto count = duckdb_struct_type_child_count(a);
      if (count != duckdb_struct_type_child_count(b)) {
        return false;
      }
      for (idx_t i = 0; i < count; i++) {
        if (!LayoutsMatch(OwnedLogicalType(duckdb_struct_type_child_type(a, i)).type,
            OwnedLogicalType(duckdb_struct_type_child_type(b, i)).type)) {
          return false;
        }
      }
      return true;
    }
    case DUCKDB_TYPE_UNION: {
      auto count = duckdb_union_type_member_count(a);
      if (count != duckdb_union_type_member_count(b)) {
        return false;
      }
      for (idx_t i = 0; i < count; i++) {
        if (!LayoutsMatch(OwnedLogicalType(duckdb_union_type_member_type(a, i)).type,
            OwnedLogicalType(duckdb_union_type_member_type(b, i)).type)) {
          return false;
        }
      }
      return true;
    }
    default:
      return true;
  }
}

// Who allocated a vector, which decides how many rows a LIST's child gets.
enum class VectorAllocation { CreateVector, DataChunk };

// Whether DuckDB's size for some part of a vector of this type could overflow.
inline bool VectorSizeOverflows(duckdb_logical_type logical_type, idx_t row_count, VectorAllocation allocation) {
  // string_t, list_entry_t, INTERVAL and the 128-bit integers.
  constexpr idx_t MaxElementWidth = 16;
  if (row_count > UINT64_MAX / MaxElementWidth) {
    return true;
  }
  switch (duckdb_get_type_id(logical_type)) {
    case DUCKDB_TYPE_ARRAY: {
      OwnedLogicalType child_type(duckdb_array_type_child_type(logical_type));
      return VectorSizeOverflows(child_type.type,
        SaturatingMultiply(row_count, duckdb_array_type_array_size(logical_type)), allocation);
    }
    case DUCKDB_TYPE_LIST:
    case DUCKDB_TYPE_MAP: {
      OwnedLogicalType child_type(duckdb_list_type_child_type(logical_type));
      return VectorSizeOverflows(child_type.type,
        allocation == VectorAllocation::DataChunk ? row_count : duckdb_vector_size(), allocation);
    }
    case DUCKDB_TYPE_STRUCT:
    case DUCKDB_TYPE_UNION:
    case DUCKDB_TYPE_VARIANT: {
      auto child_count = duckdb_struct_type_child_count(logical_type);
      for (idx_t i = 0; i < child_count; i++) {
        OwnedLogicalType child_type(duckdb_struct_type_child_type(logical_type, i));
        if (VectorSizeOverflows(child_type.type, row_count, allocation)) {
          return true;
        }
      }
      return false;
    }
    default:
      return false;
  }
}

// Throws if the size of a vector of this type overflows 64 bits. DuckDB then
// allocates the wrapped size, so the vector's memory can't be used.
inline void CheckVectorSize(Napi::Env env, duckdb_logical_type logical_type, idx_t row_count, VectorAllocation allocation) {
  if (VectorSizeOverflows(logical_type, row_count, allocation)) {
    throw Napi::RangeError::New(env, "Vector size overflows 64 bits: the type's ARRAY sizes are too large");
  }
}

// As above, for a vector of a chunk's column type.
inline void CheckChunkVectorSize(Napi::Env env, duckdb_logical_type logical_type) {
  CheckVectorSize(env, logical_type, duckdb_vector_size(), VectorAllocation::DataChunk);
}

// As above, for every column of a chunk.
inline void CheckDataChunkVectorSizes(Napi::Env env, duckdb_data_chunk chunk) {
  auto column_count = duckdb_data_chunk_get_column_count(chunk);
  for (idx_t i = 0; i < column_count; i++) {
    OwnedLogicalType logical_type(duckdb_vector_get_column_type(duckdb_data_chunk_get_vector(chunk, i)));
    CheckChunkVectorSize(env, logical_type.type);
  }
}

// Zeroes the string_t entries of rows [begin, end) of a vector of the given
// type, and of the struct and array children under those rows, so that they
// read as empty strings instead of pointing at uninitialized or freed memory.
// List children have rows of their own, zeroed as the list grows.
inline void ZeroStringData(duckdb_vector vector, duckdb_logical_type logical_type, idx_t begin, idx_t end) {
  if (!vector || begin >= end) {
    return;
  }
  auto type_id = duckdb_get_type_id(logical_type);
  if (IsStringType(type_id)) {
    auto data = reinterpret_cast<duckdb_string_t *>(duckdb_vector_get_data(vector));
    if (data) {
      memset(data + begin, 0, (end - begin) * sizeof(duckdb_string_t));
    }
    return;
  }
  if (type_id == DUCKDB_TYPE_ARRAY) {
    auto array_size = duckdb_array_type_array_size(logical_type);
    OwnedLogicalType child_type(duckdb_array_type_child_type(logical_type));
    ZeroStringData(duckdb_array_vector_get_child(vector), child_type.type,
      SaturatingMultiply(begin, array_size), SaturatingMultiply(end, array_size));
    return;
  }
  // STRUCT, UNION and VARIANT are stored as structs.
  auto child_count = duckdb_struct_type_child_count(logical_type);
  for (idx_t i = 0; i < child_count; i++) {
    OwnedLogicalType child_type(duckdb_struct_type_child_type(logical_type, i));
    if (child_type.type) {
      ZeroStringData(duckdb_struct_vector_get_child(vector, i), child_type.type, begin, end);
    }
  }
}

inline void ZeroStringData(duckdb_vector vector, idx_t begin, idx_t end) {
  if (!vector || begin >= end) {
    return;
  }
  OwnedLogicalType logical_type(duckdb_vector_get_column_type(vector));
  ZeroStringData(vector, logical_type.type, begin, end);
}

// Zeroes the string_t entries of the first row_count rows of every column.
inline void ZeroDataChunkStringData(duckdb_data_chunk chunk, idx_t row_count) {
  auto column_count = duckdb_data_chunk_get_column_count(chunk);
  for (idx_t i = 0; i < column_count; i++) {
    ZeroStringData(duckdb_data_chunk_get_vector(chunk, i), 0, row_count);
  }
}

inline void FinalizeVectorHolder(Napi::BasicEnv, duckdb_vector_holder *vector_holder_ptr) {
  delete vector_holder_ptr;
}

// Fills in the fields that come from the vector's type, logical_type.
inline Napi::External<duckdb_vector_holder> CreateExternalForVectorHolder(
  Napi::Env env,
  duckdb_vector_holder holder,
  const OwnedLogicalType &logical_type
) {
  auto type_id = duckdb_get_type_id(logical_type.type);
  holder.element_width = GetElementWidth(type_id, logical_type.type);
  holder.is_string = IsStringType(type_id);
  holder.is_list = type_id == DUCKDB_TYPE_LIST || type_id == DUCKDB_TYPE_MAP;
  holder.is_array = type_id == DUCKDB_TYPE_ARRAY;
  holder.array_size = holder.is_array ? duckdb_array_type_array_size(logical_type.type) : 0;
  holder.struct_child_count = duckdb_struct_type_child_count(logical_type.type);
  auto &type_tag = holder.scope ? CallbackVectorTypeTag : VectorTypeTag;
  return CreateExternal<duckdb_vector_holder>(env, type_tag, new duckdb_vector_holder(std::move(holder)),
    FinalizeVectorHolder);
}

inline Napi::External<duckdb_vector_holder> CreateExternalForVectorHolder(Napi::Env env, duckdb_vector_holder holder) {
  OwnedLogicalType logical_type(duckdb_vector_get_column_type(holder.vector));
  return CreateExternalForVectorHolder(env, std::move(holder), logical_type);
}

// A vector from create_vector.
inline Napi::External<duckdb_vector_holder> CreateExternalForOwnedVector(Napi::Env env, duckdb_vector vector, idx_t capacity) {
  auto owner = std::make_shared<duckdb_owned_vector>();
  owner->vector = vector;
  duckdb_vector_holder holder {};
  holder.vector = vector;
  holder.row_capacity = capacity;
  holder.owner = std::move(owner);
  return CreateExternalForVectorHolder(env, std::move(holder));
}

// Throws if the vector's size overflows, as it can in a chunk DuckDB created.
inline Napi::External<duckdb_vector_holder> CreateExternalForDataChunkVector(
  Napi::Env env,
  duckdb_vector vector,
  const std::shared_ptr<duckdb_data_chunk_holder> &data_chunk_holder
) {
  OwnedLogicalType logical_type(duckdb_vector_get_column_type(vector));
  CheckChunkVectorSize(env, logical_type.type);
  duckdb_vector_holder holder {};
  holder.vector = vector;
  holder.row_capacity = data_chunk_holder->row_capacity;
  if (data_chunk_holder->owned) {
    holder.chunk = data_chunk_holder;
  }
  holder.scope = data_chunk_holder->scope;
  return CreateExternalForVectorHolder(env, std::move(holder), logical_type);
}

// A vector passed to a callback on its own, such as a scalar function's output.
inline Napi::External<duckdb_vector_holder> CreateExternalForCallbackVector(
  Napi::Env env,
  duckdb_vector vector,
  idx_t row_capacity,
  const DuckDBCallbackScope &callback_scope
) {
  duckdb_vector_holder holder {};
  holder.vector = vector;
  holder.row_capacity = row_capacity;
  holder.scope = callback_scope.scope;
  return CreateExternalForVectorHolder(env, std::move(holder));
}

enum class ChildVectorKind { Struct, Array, List };

// A vector taken from another, which shares its parent's owner, chunk and scope.
inline Napi::External<duckdb_vector_holder> CreateExternalForChildVector(
  Napi::Env env,
  duckdb_vector child,
  const duckdb_vector_holder &parent,
  ChildVectorKind kind
) {
  duckdb_vector_holder holder {};
  holder.vector = child;
  switch (kind) {
    case ChildVectorKind::Struct:
      holder.row_capacity = parent.row_capacity;
      holder.list_parent = parent.list_parent;
      break;
    case ChildVectorKind::Array:
      holder.row_capacity = SaturatingMultiply(parent.row_capacity, parent.array_size);
      holder.list_parent = parent.list_parent;
      break;
    case ChildVectorKind::List:
      holder.row_capacity = 1;
      holder.list_parent = parent.vector;
      break;
  }
  holder.owner = parent.owner;
  holder.owner_generation = parent.owner_generation;
  holder.chunk = parent.chunk;
  holder.scope = parent.scope;
  return CreateExternalForVectorHolder(env, std::move(holder));
}

// Throws if the vector's callback has returned, or vector_reference_value has
// replaced its parent's data.
inline duckdb_vector_holder *GetVectorHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto external = value.As<Napi::External<duckdb_vector_holder>>();
  if (!external.CheckTypeTag(&VectorTypeTag) && !external.CheckTypeTag(&CallbackVectorTypeTag)) {
    throw Napi::Error::New(env, "Invalid vector argument");
  }
  auto vector_holder_ptr = external.Data();
  if (vector_holder_ptr->scope && vector_holder_ptr->scope->ended) {
    throw Napi::Error::New(env, "Vector used after its callback returned");
  }
  auto &owner = vector_holder_ptr->owner;
  if (owner && vector_holder_ptr->owner_generation != owner->generation) {
    throw Napi::Error::New(env, "Vector used after vector_reference_value replaced its parent's data");
  }
  return vector_holder_ptr;
}

inline duckdb_vector GetVectorFromExternal(Napi::Env env, Napi::Value value) {
  return GetVectorHolderFromExternal(env, value)->vector;
}

// Also throws unless the vector is a LIST or MAP. DuckDB doesn't check, and
// treats another vector's memory as a list's.
inline duckdb_vector_holder *GetListVectorHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto vector_holder_ptr = GetVectorHolderFromExternal(env, value);
  if (!vector_holder_ptr->is_list) {
    throw Napi::Error::New(env, "Vector is not a LIST or MAP");
  }
  return vector_holder_ptr;
}

inline duckdb_vector GetListVectorFromExternal(Napi::Env env, Napi::Value value) {
  return GetListVectorHolderFromExternal(env, value)->vector;
}

// Also throws unless the vector is an ARRAY, which DuckDB doesn't check either.
inline duckdb_vector_holder *GetArrayVectorHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto vector_holder_ptr = GetVectorHolderFromExternal(env, value);
  if (!vector_holder_ptr->is_array) {
    throw Napi::Error::New(env, "Vector is not an ARRAY");
  }
  return vector_holder_ptr;
}

inline uint64_t GetVectorRowCapacity(const duckdb_vector_holder &vector_holder) {
  if (!vector_holder.list_parent) {
    return vector_holder.row_capacity;
  }
  return SaturatingMultiply(duckdb_list_vector_get_size(vector_holder.list_parent), vector_holder.row_capacity);
}

inline uint64_t GetVectorDataByteCapacity(const duckdb_vector_holder &vector_holder) {
  return SaturatingMultiply(GetVectorRowCapacity(vector_holder), vector_holder.element_width);
}

// A validity mask holds a bit per row, in 64-bit words.
inline uint64_t GetVectorValidityByteCapacity(const duckdb_vector_holder &vector_holder) {
  auto rows = GetVectorRowCapacity(vector_holder);
  return (rows / 64 + (rows % 64 != 0 ? 1 : 0)) * 8;
}

// Throws unless the vector holds strings and the row is within its bound.
inline duckdb_vector GetStringVectorRowFromExternal(Napi::Env env, Napi::Value value, uint64_t row_index) {
  auto vector_holder_ptr = GetVectorHolderFromExternal(env, value);
  if (!vector_holder_ptr->is_string) {
    throw Napi::Error::New(env, "Vector does not hold strings");
  }
  auto row_capacity = GetVectorRowCapacity(*vector_holder_ptr);
  if (row_index >= row_capacity) {
    throw Napi::RangeError::New(env,
      "Vector row index " + std::to_string(row_index) + " is out of range (capacity: " +
      std::to_string(row_capacity) + ")");
  }
  return vector_holder_ptr->vector;
}
