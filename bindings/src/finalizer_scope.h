#pragma once

// Marks the calling thread as running a finalizer, for as long as it exists.
//
// A finalizer can run DuckDB work, for example when collecting an appender
// flushes it. It must not call JS, so a callback reached that way checks
// Active() and fails instead of running its JS function.
class DuckDBFinalizerScope {

public:

  DuckDBFinalizerScope() : was_active(active) {
    active = true;
  }

  ~DuckDBFinalizerScope() {
    active = was_active;
  }

  DuckDBFinalizerScope(const DuckDBFinalizerScope &) = delete;
  DuckDBFinalizerScope &operator=(const DuckDBFinalizerScope &) = delete;

  static bool Active() {
    return active;
  }

private:

  static inline thread_local bool active = false;

  const bool was_active;

};
