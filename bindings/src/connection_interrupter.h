#pragma once

#include "duckdb.h"
#include <memory>
#include <mutex>
#include <utility>

// Interrupts what a connection is running, from any thread, for as long as it is
// connected. Shared by the connection's holder and whatever may need to interrupt
// it.
class DuckDBConnectionInterrupter {

public:

  explicit DuckDBConnectionInterrupter(duckdb_connection connection_in) : connection(connection_in) {}

  DuckDBConnectionInterrupter(const DuckDBConnectionInterrupter &) = delete;
  DuckDBConnectionInterrupter &operator=(const DuckDBConnectionInterrupter &) = delete;

  // Does nothing once disconnected.
  void Interrupt() {
    std::lock_guard<std::mutex> lock(mutex);
    if (connection) {
      duckdb_interrupt(connection);
    }
  }

  // Call before duckdb_disconnect, which frees the connection.
  void Disconnect() {
    std::lock_guard<std::mutex> lock(mutex);
    connection = nullptr;
  }

private:

  std::mutex mutex;
  duckdb_connection connection;

};

// Marks the calling thread as running DuckDB work for a connection, for as long as
// it exists. DuckDB binds functions on that thread, so a bind callback can use
// Current() to find out which connection it is for.
class DuckDBConnectionScope {

public:

  // The interrupter may be null, if the connection isn't known.
  explicit DuckDBConnectionScope(std::shared_ptr<DuckDBConnectionInterrupter> interrupter_in)
    : interrupter(std::move(interrupter_in)), previous(current) {
    current = this;
  }

  ~DuckDBConnectionScope() {
    current = previous;
  }

  DuckDBConnectionScope(const DuckDBConnectionScope &) = delete;
  DuckDBConnectionScope &operator=(const DuckDBConnectionScope &) = delete;

  // Null outside of any scope, or if the connection isn't known.
  static std::shared_ptr<DuckDBConnectionInterrupter> Current() {
    return current ? current->interrupter : nullptr;
  }

private:

  static inline thread_local const DuckDBConnectionScope *current = nullptr;

  const std::shared_ptr<DuckDBConnectionInterrupter> interrupter;
  const DuckDBConnectionScope *const previous;

};
