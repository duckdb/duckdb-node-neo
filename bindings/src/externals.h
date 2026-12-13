#pragma once

#include "napi_setup.h"
#include "duckdb.h"
#include "type_tags.h"
#include <memory>
#include <unordered_map>
#include <unordered_set>

// Externals

template<typename T, typename Finalizer>
Napi::External<T> CreateExternal(Napi::Env env, const napi_type_tag &type_tag, T *data, Finalizer finalizer) {
  auto external = Napi::External<T>::New(env, data, finalizer);
  external.TypeTag(&type_tag);
  return external;
}

template<typename T>
Napi::External<T> CreateExternalWithoutFinalizer(Napi::Env env, const napi_type_tag &type_tag, T *data) {
  auto external = Napi::External<T>::New(env, data);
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
// or throws. An external used after that throws. Both happen on the JS thread.
//
// Buffers read from those vectors need no guard: this addon builds without
// external buffers, so they are copies.

struct duckdb_callback_scope {
  bool ended = false;
};

// Ends its scope when destroyed, including when the callback throws.
class DuckDBCallbackScope {
public:
  DuckDBCallbackScope() : scope(std::make_shared<duckdb_callback_scope>()) {}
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

// For data chunks and vectors, which come either from a callback, under
// callback_type_tag, or from elsewhere, under type_tag. If scope_out is given, it
// is set to the callback's scope, or to null.
template<typename T>
T GetPossiblyCallbackHandleFromExternal(
  Napi::Env env,
  const napi_type_tag &type_tag,
  const napi_type_tag &callback_type_tag,
  Napi::Value value,
  const char *error_message,
  const char *ended_message,
  const std::shared_ptr<duckdb_callback_scope> **scope_out
) {
  auto external = value.As<Napi::External<void>>();
  if (external.CheckTypeTag(&type_tag)) {
    if (scope_out) {
      *scope_out = nullptr;
    }
    return static_cast<T>(external.Data());
  }
  if (!external.CheckTypeTag(&callback_type_tag)) {
    throw Napi::Error::New(env, error_message);
  }
  auto holder_ptr = static_cast<duckdb_callback_handle_holder<T>*>(external.Data());
  if (holder_ptr->scope->ended) {
    throw Napi::Error::New(env, ended_message);
  }
  if (scope_out) {
    *scope_out = &holder_ptr->scope;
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

inline void FinalizeCatalogEntry(Napi::BasicEnv, duckdb_catalog_entry entry) {
  duckdb_destroy_catalog_entry(&entry);
}

inline Napi::External<_duckdb_catalog_entry> CreateExternalForCatalogEntry(Napi::Env env, duckdb_catalog_entry entry) {
  return CreateExternal<_duckdb_catalog_entry>(env, CatalogEntryTypeTag, entry, FinalizeCatalogEntry);
}

inline duckdb_catalog_entry GetCatalogEntryFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_catalog_entry>(env, CatalogEntryTypeTag, value, "Invalid catalog entry argument");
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

inline void FinalizeConfig(Napi::BasicEnv, duckdb_config config) {
  if (config) {
    duckdb_destroy_config(&config);
    config = nullptr;
  }
}

inline Napi::External<_duckdb_config> CreateExternalForConfig(Napi::Env env, duckdb_config config) {
  return CreateExternal<_duckdb_config>(env, ConfigTypeTag, config, FinalizeConfig);
}

inline duckdb_config GetConfigFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_config>(env, ConfigTypeTag, value, "Invalid config argument");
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

  ~duckdb_connection_holder() {
    // duckdb_disconnect is a no-op if already disconnected
    duckdb_disconnect(&connection);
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
    // duckdb_disconnect is a no-op if already disconnected
    duckdb_disconnect(&connection_holder_ptr->connection);
  }
}

inline void ReleaseConnectionInFlight(duckdb_connection_holder *connection_holder_ptr) {
  connection_holder_ptr->in_flight--;
  if (connection_holder_ptr->disconnected && connection_holder_ptr->in_flight == 0) {
    duckdb_disconnect(&connection_holder_ptr->connection);
  }
}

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

inline const std::shared_ptr<duckdb_client_context_holder> &GetConnectedClientContextHolderFromExternal(Napi::Env env, Napi::Value value) {
  auto &client_context_holder = GetClientContextHolderFromExternal(env, value);
  auto &connection_holder = client_context_holder->connection_holder;
  if (connection_holder && connection_holder->disconnected) {
    throw Napi::Error::New(env, "Connection disconnected");
  }
  return client_context_holder;
}

// Keeps the client context the catalog came from, and through it the database.
struct duckdb_catalog_holder {
  duckdb_catalog catalog;
  std::shared_ptr<duckdb_client_context_holder> client_context_holder;

  ~duckdb_catalog_holder() {
    duckdb_destroy_catalog(&catalog);
  }
};

inline void FinalizeCatalogHolder(Napi::BasicEnv, duckdb_catalog_holder *catalog_holder_ptr) {
  delete catalog_holder_ptr;
}

inline Napi::External<duckdb_catalog_holder> CreateExternalForCatalog(
  Napi::Env env,
  duckdb_catalog catalog,
  std::shared_ptr<duckdb_client_context_holder> client_context_holder
) {
  return CreateExternal<duckdb_catalog_holder>(env, CatalogTypeTag,
    new duckdb_catalog_holder { catalog, std::move(client_context_holder) }, FinalizeCatalogHolder);
}

inline duckdb_catalog_holder *GetCatalogHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_catalog_holder>(env, CatalogTypeTag, value, "Invalid catalog argument");
}

inline duckdb_catalog GetCatalogFromExternal(Napi::Env env, Napi::Value value) {
  return GetCatalogHolderFromExternal(env, value)->catalog;
}

// Null for a callback client context whose connection was not found.
inline duckdb_database_holder *GetDatabaseHolderOfClientContext(const duckdb_client_context_holder &client_context_holder) {
  auto &connection_holder = client_context_holder.connection_holder;
  return connection_holder ? connection_holder->database_holder.get() : nullptr;
}

// Throws unless the catalog's database is open and is the client context's. If
// either database is unknown, only the catalog's own client context passes.
inline void CheckCatalogMatchesClientContext(
  Napi::Env env,
  const duckdb_catalog_holder &catalog_holder,
  const std::shared_ptr<duckdb_client_context_holder> &client_context_holder
) {
  auto catalog_database_holder_ptr = GetDatabaseHolderOfClientContext(*catalog_holder.client_context_holder);
  if (catalog_database_holder_ptr && catalog_database_holder_ptr->closed) {
    throw Napi::Error::New(env, "Instance closed");
  }
  if (client_context_holder == catalog_holder.client_context_holder) {
    return;
  }
  auto database_holder_ptr = GetDatabaseHolderOfClientContext(*client_context_holder);
  if (!catalog_database_holder_ptr || !database_holder_ptr) {
    throw Napi::Error::New(env,
      "Catalog's instance is unknown; use the client context the catalog came from");
  }
  if (database_holder_ptr != catalog_database_holder_ptr) {
    throw Napi::Error::New(env, "Catalog belongs to a different instance than the client context");
  }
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

inline void FinalizeDataChunk(Napi::BasicEnv, duckdb_data_chunk chunk) {
  if (chunk) {
    duckdb_destroy_data_chunk(&chunk);
    chunk = nullptr;
  }
}

inline Napi::External<_duckdb_data_chunk> CreateExternalForDataChunk(Napi::Env env, duckdb_data_chunk chunk) {
  return CreateExternal<_duckdb_data_chunk>(env, DataChunkTypeTag, chunk, FinalizeDataChunk);
}

inline Napi::External<duckdb_callback_handle_holder<duckdb_data_chunk>> CreateExternalForCallbackDataChunk(
  Napi::Env env,
  duckdb_data_chunk chunk,
  const DuckDBCallbackScope &callback_scope
) {
  return CreateExternalForCallbackHandle(env, CallbackDataChunkTypeTag, chunk, callback_scope);
}

// Throws if the chunk was passed to a callback that has returned.
inline duckdb_data_chunk GetDataChunkFromExternal(
  Napi::Env env,
  Napi::Value value,
  const std::shared_ptr<duckdb_callback_scope> **scope_out = nullptr
) {
  return GetPossiblyCallbackHandleFromExternal<duckdb_data_chunk>(env, DataChunkTypeTag, CallbackDataChunkTypeTag, value,
    "Invalid data chunk argument", "Data chunk used after its callback returned", scope_out);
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

inline Napi::External<_duckdb_logical_type> CreateExternalForLogicalTypeWithoutFinalizer(Napi::Env env, duckdb_logical_type logical_type) {
  return CreateExternalWithoutFinalizer<_duckdb_logical_type>(env, LogicalTypeTypeTag, logical_type);
}

inline duckdb_logical_type GetLogicalTypeFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<_duckdb_logical_type>(env, LogicalTypeTypeTag, value, "Invalid logical type argument");
}

// A pending result can be destroyed explicitly while execute_pending is still
// using it on a worker thread. The worker counts itself in in_flight; an explicit
// destroy then only sets destroy_requested, and the last worker to finish
// destroys it. Both fields are only touched on the JS thread.
struct duckdb_pending_result_holder {
  duckdb_pending_result pending_result;
  uint32_t in_flight;
  bool destroy_requested;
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

inline Napi::External<duckdb_pending_result_holder> CreateExternalForPendingResult(Napi::Env env, duckdb_pending_result pending_result) {
  auto pending_result_holder_ptr = new duckdb_pending_result_holder { pending_result, 0, false };
  return CreateExternal<duckdb_pending_result_holder>(env, PendingResultTypeTag, pending_result_holder_ptr, FinalizePendingResultHolder);
}

inline duckdb_pending_result_holder *GetPendingResultHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_pending_result_holder>(env, PendingResultTypeTag, value, "Invalid pending result argument");
}

// Throws if the pending result has been destroyed, or its destroy requested.
inline duckdb_pending_result GetPendingResultFromExternal(Napi::Env env, Napi::Value value) {
  auto pending_result_holder_ptr = GetPendingResultHolderFromExternal(env, value);
  if (pending_result_holder_ptr->destroy_requested) {
    throw Napi::Error::New(env, "Pending result destroyed");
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

inline Napi::External<duckdb_prepared_statement_holder> CreateExternalForPreparedStatement(Napi::Env env, duckdb_prepared_statement prepared_statement) {
  auto prepared_statement_holder_ptr = new duckdb_prepared_statement_holder { prepared_statement, 0, false };
  return CreateExternal<duckdb_prepared_statement_holder>(env, PreparedStatementTypeTag, prepared_statement_holder_ptr, FinalizePreparedStatementHolder);
}

inline duckdb_prepared_statement_holder *GetPreparedStatementHolderFromExternal(Napi::Env env, Napi::Value value) {
  return GetDataFromExternal<duckdb_prepared_statement_holder>(env, PreparedStatementTypeTag, value, "Invalid prepared statement argument");
}

// Null once destroyed, even while the destroy is deferred.
inline duckdb_prepared_statement GetPreparedStatementFromExternal(Napi::Env env, Napi::Value value) {
  auto prepared_statement_holder_ptr = GetPreparedStatementHolderFromExternal(env, value);
  return prepared_statement_holder_ptr->destroy_requested ? nullptr : prepared_statement_holder_ptr->prepared;
}

// For bindings that change the bound values, which an execute in flight reads
// on its worker thread. Null once destroyed, like the above.
inline duckdb_prepared_statement GetPreparedStatementToBindFromExternal(Napi::Env env, Napi::Value value) {
  auto prepared_statement_holder_ptr = GetPreparedStatementHolderFromExternal(env, value);
  if (prepared_statement_holder_ptr->destroy_requested) {
    return nullptr;
  }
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

inline void FinalizeVector(Napi::BasicEnv, duckdb_vector vector) {
  if (vector) {
    duckdb_destroy_vector(&vector);
    vector = nullptr;
  }
}

// A vector created in its own right, which owns its memory and is destroyed when
// it is collected. Contrast with the borrowed form below.
inline Napi::External<_duckdb_vector> CreateExternalForVector(Napi::Env env, duckdb_vector vector) {
  return CreateExternal<_duckdb_vector>(env, VectorTypeTag, vector, FinalizeVector);
}

inline Napi::External<_duckdb_vector> CreateExternalForVectorWithoutFinalizer(Napi::Env env, duckdb_vector vector) {
  // A vector belonging to a data chunk lives as long as that chunk and must not
  // be destroyed on its own. Both forms share a type tag, since either can be
  // passed wherever a vector is accepted; only ownership differs.
  return CreateExternalWithoutFinalizer<_duckdb_vector>(env, VectorTypeTag, vector);
}

inline Napi::External<duckdb_callback_handle_holder<duckdb_vector>> CreateExternalForCallbackVector(
  Napi::Env env,
  duckdb_vector vector,
  const std::shared_ptr<duckdb_callback_scope> &scope
) {
  return CreateExternalForCallbackHandle(env, CallbackVectorTypeTag, vector, scope);
}

// A vector belonging to a data chunk or to another vector, in the callback scope
// of its parent if it has one.
inline Napi::Value CreateExternalForChildVector(
  Napi::Env env,
  duckdb_vector vector,
  const std::shared_ptr<duckdb_callback_scope> *scope
) {
  if (scope) {
    return CreateExternalForCallbackVector(env, vector, *scope);
  }
  return CreateExternalForVectorWithoutFinalizer(env, vector);
}

// Throws if the vector came from a callback that has returned.
inline duckdb_vector GetVectorFromExternal(
  Napi::Env env,
  Napi::Value value,
  const std::shared_ptr<duckdb_callback_scope> **scope_out = nullptr
) {
  return GetPossiblyCallbackHandleFromExternal<duckdb_vector>(env, VectorTypeTag, CallbackVectorTypeTag, value,
    "Invalid vector argument", "Vector used after its callback returned", scope_out);
}
