#pragma once

#include "conversion_helpers.h"
#include "externals.h"
#include "bindings_config.h"
#include <optional>
#include <string>

// Promise workers

class PromiseWorker : public Napi::AsyncWorker {

public:

  PromiseWorker(Napi::Env env) : AsyncWorker(env) {
  }

  // Call once, right after Queue(). The deferred is created here rather than
  // in the constructor: a deferred that is never settled leaks, and a derived
  // constructor can throw (for example, for a destroyed handle).
  Napi::Promise Promise() {
    deferred_.emplace(Napi::Promise::Deferred::New(Env()));
    return deferred_->Promise();
  }

protected:

  // Runs on the JS thread. Throwing a Napi::Error rejects the promise. Also runs
  // when the env is stopping, where it throws; it must free or hand over what
  // Execute created either way, which CreateExternal does.
  virtual Napi::Value Result() = 0;

  void OnOK() override {
    try {
      auto result = Result();
      if (deferred_) {
        deferred_->Resolve(result);
      }
    } catch (const Napi::Error &e) {
      Reject(e);
    }
  }

  void OnError(const Napi::Error &e) override {
    Reject(e);
  }

private:

  void Reject(const Napi::Error &e) {
    if (deferred_) {
      deferred_->Reject(e.Value());
    }
  }

  // Empty if the env stopped between Queue() and Promise().
  std::optional<Napi::Promise::Deferred> deferred_;

};

// A config with the default duckdb_api value, for opening a database when no
// config was given. Destroys the config, if one was created, when it goes out of
// scope; a database doesn't need its config after the open returns.
class DefaultConfig {

public:

  DefaultConfig() = default;
  DefaultConfig(const DefaultConfig &) = delete;
  DefaultConfig &operator=(const DefaultConfig &) = delete;

  ~DefaultConfig() {
    duckdb_destroy_config(&config_);
  }

  // Call at most once. Returns an error message, or null on success.
  const char *Create() {
    if (duckdb_create_config(&config_)) {
      return "Failed to create config";
    }
    if (duckdb_set_config(config_, "duckdb_api", DEFAULT_DUCKDB_API)) {
      return "Failed to set duckdb_api";
    }
    return nullptr;
  }

  duckdb_config Get() const {
    return config_;
  }

private:

  duckdb_config config_ = nullptr;

};

class GetOrCreateFromCacheWorker : public PromiseWorker {

public:

  GetOrCreateFromCacheWorker(Napi::Env env, Napi::Value instanceCacheValue, std::optional<std::string> path, Napi::Value configValue)
      : PromiseWorker(env),
      instance_cache_(GetInstanceCacheFromExternal(env, instanceCacheValue)),
      instanceCacheValueRef_(MakeValueRef(instanceCacheValue)),
      path_(path),
      config_(configValue.IsUndefined() ? nullptr : GetConfigFromExternal(env, configValue)),
      configValueRef_(MakeValueRef(configValue))
    {
    }

protected:

  void Execute() override {
    const char *path = nullptr;
    if (path_) {
      path = path_->c_str();
    }
    DefaultConfig default_config;
    if (!config_) {
      if (auto config_error = default_config.Create()) {
        SetError(config_error);
        return;
      }
    }
    auto config = config_ ? config_ : default_config.Get();
    char *error = nullptr;
    if (duckdb_get_or_create_from_cache(instance_cache_, path, &database_, config, &error)) {
      if (error != nullptr) {
        SetError(error);
        duckdb_free(error);
      } else {
        SetError("Failed to get or create from cache");
      }
    }
  }

  Napi::Value Result() override {
    return CreateExternalForDatabase(Env(), database_);
  }

private:

  duckdb_instance_cache instance_cache_;
  Napi::Reference<Napi::Value> instanceCacheValueRef_;
  std::optional<std::string> path_;
  duckdb_config config_;
  Napi::Reference<Napi::Value> configValueRef_;
  duckdb_database database_ = nullptr;

};

class OpenWorker : public PromiseWorker {

public:

  OpenWorker(Napi::Env env, std::optional<std::string> path, Napi::Value configValue)
    : PromiseWorker(env),
    path_(path),
    config_(configValue.IsUndefined() ? nullptr : GetConfigFromExternal(env, configValue)),
    configValueRef_(MakeValueRef(configValue))
  {
  }

protected:

  void Execute() override {
    const char *path = nullptr;
    if (path_) {
      path = path_->c_str();
    }
    DefaultConfig default_config;
    if (!config_) {
      if (auto config_error = default_config.Create()) {
        SetError(config_error);
        return;
      }
    }
    auto config = config_ ? config_ : default_config.Get();
    char *error = nullptr;
    if (duckdb_open_ext(path, &database_, config, &error)) {
      if (error != nullptr) {
        SetError(error);
        duckdb_free(error);
      } else {
        SetError("Failed to open");
      }
    }
  }

  Napi::Value Result() override {
    return CreateExternalForDatabase(Env(), database_);
  }

private:

  std::optional<std::string> path_;
  duckdb_config config_;
  Napi::Reference<Napi::Value> configValueRef_;
  duckdb_database database_ = nullptr;

};

// Counted as a connect in flight on its database.
class ConnectWorker : public PromiseWorker {

public:

  ConnectWorker(Napi::Env env, Napi::Value databaseValue)
    : PromiseWorker(env),
    database_holder_(GetDatabaseHolderFromExternal(env, databaseValue)),
    database_(database_holder_->closed ? nullptr : database_holder_->database)
  {
    if (database_) {
      database_holder_->connects_in_flight++;
    }
  }

  ~ConnectWorker() {
    if (database_) {
      ReleaseDatabaseConnectInFlight(database_holder_.get());
    }
  }

protected:

  void Execute() override {
    if (!database_) {
      SetError("Failed to connect: instance closed");
      return;
    }
    if (duckdb_connect(database_, &connection_)) {
      SetError("Failed to connect");
      return;
    }
    duckdb_client_context client_context = nullptr;
    duckdb_connection_get_client_context(connection_, &client_context);
    if (!client_context) {
      duckdb_disconnect(&connection_);
      SetError("Failed to connect: failed to get client context");
      return;
    }
    connection_id_ = duckdb_client_context_get_connection_id(client_context);
    duckdb_destroy_client_context(&client_context);
  }

  Napi::Value Result() override {
    if (database_holder_->closed) {
      duckdb_disconnect(&connection_);
      throw Napi::Error::New(Env(), "Failed to connect: instance closed");
    }
    return CreateExternalForConnection(Env(), connection_, connection_id_, database_holder_);
  }

private:

  std::shared_ptr<duckdb_database_holder> database_holder_;
  // Null if the database was already closed.
  duckdb_database database_;
  duckdb_connection connection_ = nullptr;
  idx_t connection_id_ = 0;

};

// A worker that uses a connection on the thread pool. Counted as in flight on
// the connection, so that disconnect_sync defers duckdb_disconnect until it is
// done. Constructed and destroyed on the JS thread.
class ConnectionWorker : public PromiseWorker {

public:

  ConnectionWorker(Napi::Env env, Napi::Value connectionValue)
    : PromiseWorker(env),
    connection_holder_(GetConnectionHolderFromExternal(env, connectionValue)),
    connection_(GetConnectionOfHolder(*connection_holder_))
  {
    if (connection_) {
      connection_holder_->in_flight++;
    }
  }

  ~ConnectionWorker() {
    if (connection_) {
      ReleaseConnectionInFlight(connection_holder_.get());
    }
  }

protected:

  std::shared_ptr<duckdb_connection_holder> connection_holder_;
  // Null if the connection was already disconnected.
  duckdb_connection connection_;

};

class QueryWorker : public ConnectionWorker {

public:

  QueryWorker(Napi::Env env, Napi::Value connectionValue, std::string query)
    : ConnectionWorker(env, connectionValue),
    query_(query)
  {
  }

protected:

  void Execute() override {
    if (!connection_) {
      SetError("Failed to query: connection disconnected");
      return;
    }
    DuckDBConnectionScope connection_scope(connection_holder_->interrupter);
    result_ptr_ = reinterpret_cast<duckdb_result*>(duckdb_malloc(sizeof(duckdb_result)));
    result_ptr_->internal_data = nullptr;
    result_ptr_->deprecated_columns = nullptr;
    if (duckdb_query(connection_, query_.c_str(), result_ptr_)) {
      auto error = duckdb_result_error(result_ptr_);
      if (error) {
        SetError(error);
      } else {
        SetError("Failed to query");
      }
      duckdb_destroy_result(result_ptr_);
      duckdb_free(result_ptr_);
      result_ptr_ = nullptr;
    }
  }

  Napi::Value Result() override {
    return CreateExternalForResult(Env(), result_ptr_);
  }

private:

  std::string query_;
  duckdb_result *result_ptr_ = nullptr;

};

class PrepareWorker : public ConnectionWorker {

public:

  PrepareWorker(Napi::Env env, Napi::Value connectionValue, std::string query)
    : ConnectionWorker(env, connectionValue),
    query_(query)
  {
  }

protected:

  void Execute() override {
    if (!connection_) {
      SetError("Failed to prepare: connection disconnected");
      return;
    }
    DuckDBConnectionScope connection_scope(connection_holder_->interrupter);
    if (duckdb_prepare(connection_, query_.c_str(), &prepared_statement_)) {
      if (prepared_statement_) {
        SetError(duckdb_prepare_error(prepared_statement_));
        duckdb_destroy_prepare(&prepared_statement_);
      } else {
        SetError("Failed to prepare");
      }
    }
  }

  Napi::Value Result() override {
    return CreateExternalForPreparedStatement(Env(), prepared_statement_, connection_holder_);
  }

private:

  std::string query_;
  duckdb_prepared_statement prepared_statement_ = nullptr;

};

// A worker that executes a prepared statement on the thread pool. Counted as in
// flight on the statement, which defers an explicit destroy and makes binds
// throw until it is done. Constructed and destroyed on the JS thread.
class PreparedStatementWorker : public PromiseWorker {

public:

  PreparedStatementWorker(Napi::Env env, Napi::Value preparedStatementValue)
    : PromiseWorker(env),
    preparedStatementValueRef_(MakeValueRef(preparedStatementValue)),
    counted_holder_ptr_(GetLivePreparedStatementHolderFromExternal(env, preparedStatementValue)),
    connection_in_flight_(counted_holder_ptr_->connection_holder)
  {
    prepared_statement_ = counted_holder_ptr_->prepared;
    counted_holder_ptr_->in_flight++;
  }

  ~PreparedStatementWorker() {
    ReleaseInFlight();
  }

protected:

  // Released before the promise settles, so a bind in its reactions succeeds.
  void OnOK() override {
    ReleaseInFlight();
    PromiseWorker::OnOK();
  }

  void OnError(const Napi::Error &e) override {
    ReleaseInFlight();
    PromiseWorker::OnError(e);
  }

  std::shared_ptr<DuckDBConnectionInterrupter> ConnectionInterrupter() const {
    return connection_in_flight_.Interrupter();
  }

  duckdb_prepared_statement prepared_statement_;

private:

  void ReleaseInFlight() {
    if (counted_holder_ptr_) {
      ReleasePreparedStatementInFlight(counted_holder_ptr_);
      counted_holder_ptr_ = nullptr;
    }
  }

  Napi::Reference<Napi::Value> preparedStatementValueRef_;
  // Set while this worker is counted in the holder's in_flight.
  duckdb_prepared_statement_holder *counted_holder_ptr_;
  const ConnectionInFlight connection_in_flight_;

};

class ExecutePreparedWorker : public PreparedStatementWorker {

public:

  ExecutePreparedWorker(Napi::Env env, Napi::Value preparedStatementValue)
    : PreparedStatementWorker(env, preparedStatementValue)
  {
  }

protected:

  void Execute() override {
    DuckDBConnectionScope connection_scope(ConnectionInterrupter());
    result_ptr_ = reinterpret_cast<duckdb_result*>(duckdb_malloc(sizeof(duckdb_result)));
    result_ptr_->internal_data = nullptr;
    result_ptr_->deprecated_columns = nullptr;
    if (duckdb_execute_prepared(prepared_statement_, result_ptr_)) {
      auto error = duckdb_result_error(result_ptr_);
      if (error) {
        SetError(error);
      } else {
        SetError("Failed to execute prepared statement");
      }
      duckdb_destroy_result(result_ptr_);
      duckdb_free(result_ptr_);
      result_ptr_ = nullptr;
    }
  }

  Napi::Value Result() override {
    return CreateExternalForResult(Env(), result_ptr_);
  }

private:

  duckdb_result *result_ptr_ = nullptr;

};

class ExecutePreparedStreamingWorker : public PreparedStatementWorker {

public:

  ExecutePreparedStreamingWorker(Napi::Env env, Napi::Value preparedStatementValue)
    : PreparedStatementWorker(env, preparedStatementValue)
  {
  }

protected:

  void Execute() override {
    DuckDBConnectionScope connection_scope(ConnectionInterrupter());
    result_ptr_ = reinterpret_cast<duckdb_result*>(duckdb_malloc(sizeof(duckdb_result)));
    result_ptr_->internal_data = nullptr;
    result_ptr_->deprecated_columns = nullptr;
    if (duckdb_execute_prepared_streaming(prepared_statement_, result_ptr_)) {
      auto error = duckdb_result_error(result_ptr_);
      if (error) {
        SetError(error);
      } else {
        SetError("Failed to execute prepared statement");
      }
      duckdb_destroy_result(result_ptr_);
      duckdb_free(result_ptr_);
      result_ptr_ = nullptr;
    }
  }

  Napi::Value Result() override {
    return CreateExternalForResult(Env(), result_ptr_);
  }

private:

  duckdb_result *result_ptr_ = nullptr;

};

class ExtractStatementsWorker : public ConnectionWorker {

public:

  ExtractStatementsWorker(Napi::Env env, Napi::Value connectionValue, std::string query)
    : ConnectionWorker(env, connectionValue),
    query_(query)
  {
  }

protected:

  void Execute() override {
    if (!connection_) {
      SetError("Failed to extract statements: connection disconnected");
      return;
    }
    statement_count_ = duckdb_extract_statements(connection_, query_.c_str(), &extracted_statements_);
  }

  Napi::Value Result() override {
    auto extracted_statements_and_count_obj = Napi::Object::New(Env());
    extracted_statements_and_count_obj.Set("extracted_statements", CreateExternalForExtractedStatements(Env(), extracted_statements_));
    extracted_statements_and_count_obj.Set("statement_count", Napi::Number::New(Env(), statement_count_));
    return extracted_statements_and_count_obj;
  }

private:

  std::string query_;
  duckdb_extracted_statements extracted_statements_ = nullptr;
  idx_t statement_count_ = 0;

};

class PrepareExtractedStatementWorker : public ConnectionWorker {

public:

  PrepareExtractedStatementWorker(Napi::Env env, Napi::Value connectionValue, Napi::Value extractedStatementsValue, idx_t index)
    : ConnectionWorker(env, connectionValue),
    extracted_statements_(GetExtractedStatementsFromExternal(env, extractedStatementsValue)),
    extractedStatementsValueRef_(MakeValueRef(extractedStatementsValue)),
    index_(index)
  {
  }

protected:

  void Execute() override {
    if (!connection_) {
      SetError("Failed to prepare extracted statement: connection disconnected");
      return;
    }
    DuckDBConnectionScope connection_scope(connection_holder_->interrupter);
    if (duckdb_prepare_extracted_statement(connection_, extracted_statements_, index_, &prepared_statement_)) {
      if (prepared_statement_) {
        SetError(duckdb_prepare_error(prepared_statement_));
        duckdb_destroy_prepare(&prepared_statement_);
      } else {
        SetError("Failed to prepare extracted statement");
      }
    }
  }

  Napi::Value Result() override {
    return CreateExternalForPreparedStatement(Env(), prepared_statement_, connection_holder_);
  }

private:

  duckdb_extracted_statements extracted_statements_;
  Napi::Reference<Napi::Value> extractedStatementsValueRef_;
  idx_t index_;
  duckdb_prepared_statement prepared_statement_ = nullptr;

};

class ExecutePendingWorker : public PromiseWorker {

public:

  ExecutePendingWorker(Napi::Env env, Napi::Value pendingResultValue)
    : PromiseWorker(env),
    pending_result_holder_ptr_(GetPendingResultHolderFromExternal(env, pendingResultValue)),
    pending_result_(GetPendingResultFromExternal(env, pendingResultValue)),
    pendingResultValueRef_(MakeValueRef(pendingResultValue)),
    connection_in_flight_(pending_result_holder_ptr_->connection_holder)
  {
    // Refuses any other use of the pending result from now on, except destroy.
    pending_result_holder_ptr_->executed = true;
    // Defers an explicit destroy until this worker is done.
    pending_result_holder_ptr_->in_flight++;
  }

  ~ExecutePendingWorker() {
    ReleasePendingResultInFlight(pending_result_holder_ptr_);
  }

protected:

  void Execute() override {
    DuckDBConnectionScope connection_scope(connection_in_flight_.Interrupter());
    result_ptr_ = reinterpret_cast<duckdb_result*>(duckdb_malloc(sizeof(duckdb_result)));
    result_ptr_->internal_data = nullptr;
    result_ptr_->deprecated_columns = nullptr;
    if (duckdb_execute_pending(pending_result_, result_ptr_)) {
      auto error = duckdb_result_error(result_ptr_);
      if (error) {
        SetError(error);
      } else {
        SetError("Failed to execute pending result");
      }
      duckdb_destroy_result(result_ptr_);
      duckdb_free(result_ptr_);
      result_ptr_ = nullptr;
    }
  }

  Napi::Value Result() override {
    return CreateExternalForResult(Env(), result_ptr_);
  }

private:

  duckdb_pending_result_holder *pending_result_holder_ptr_;
  duckdb_pending_result pending_result_;
  Napi::Reference<Napi::Value> pendingResultValueRef_;
  const ConnectionInFlight connection_in_flight_;
  duckdb_result *result_ptr_ = nullptr;

};

class FetchWorker : public PromiseWorker {

public:

  FetchWorker(Napi::Env env, Napi::Value resultValue)
    : PromiseWorker(env),
    result_holder_ptr_(GetResultHolderFromExternal(env, resultValue)),
    result_ptr_(GetResultFromExternal(env, resultValue)),
    resultValueRef_(MakeValueRef(resultValue))
  {
    // Defers an explicit destroy until this worker is done.
    result_holder_ptr_->in_flight++;
  }

  ~FetchWorker() {
    ReleaseResultInFlight(result_holder_ptr_);
  }

protected:

  void Execute() override {
    data_chunk_ = duckdb_fetch_chunk(*result_ptr_);
    streamed_ = duckdb_result_is_streaming(*result_ptr_);
    if (auto error = duckdb_result_error(result_ptr_)) {
      if (data_chunk_) {
        duckdb_destroy_data_chunk(&data_chunk_);
      }
      SetError(error);
    }
  }

  Napi::Value Result() override {
    return streamed_
      ? CreateExternalForStreamedDataChunk(Env(), data_chunk_)
      : CreateExternalForMaterializedDataChunk(Env(), data_chunk_);
  }

private:

  duckdb_result_holder *result_holder_ptr_;
  duckdb_result *result_ptr_;
  Napi::Reference<Napi::Value> resultValueRef_;
  duckdb_data_chunk data_chunk_ = nullptr;
  bool streamed_ = false;

};
