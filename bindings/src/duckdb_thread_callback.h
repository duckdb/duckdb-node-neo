#pragma once

#include "napi_setup.h"
#include "duckdb.h"
#include "finalizer_scope.h"
#include "napi_ref_reaper.h"
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>

// A JS function that DuckDB invokes, from any thread.
//
// DuckDB usually calls the bind and main callbacks of a scalar function -- and,
// for other function families, init and local init as well -- on worker threads.
// JS can only run on the JS thread, so each such call is handed to a thread-safe
// function and the calling DuckDB thread blocks until it has run.
//
// Some bindings run DuckDB work on the JS thread itself, for example
// pending_execute_task and appender_flush_sync. A callback reached from there
// calls the JS function directly.
//
// Where JS can't run, which is in a finalizer and once the env is gone, the
// callback reports an error to DuckDB without calling the JS function.
//
// While the JS thread runs DuckDB work, a call from another thread can't run
// until that work returns. If the work waits for that call, both wait forever.
//
// Three lifetime rules are encoded here. Each of them was a bug before it was a
// rule, and each fails silently until it doesn't, so new function families should
// use this rather than hand-rolling the same sequence:
//
//  1. Thread-safe functions are created referenced, and a referenced one holds the
//     event loop open. One that outlives a query would keep the process alive, so
//     it is unreferenced immediately. Nothing is lost by doing so: a call in
//     flight is always inside a query, and that query's async worker holds the
//     loop open on its own.
//  2. Node destroys thread-safe functions during env teardown, before it runs
//     finalizers. Releasing one from a finalizer after that point is a
//     use-after-free, so the release is skipped once the env is gone. Nothing
//     leaks by skipping it, since Node has already destroyed them.
//  3. Replacing a callback releases the one it replaces, so repeatedly setting a
//     callback does not accumulate thread-safe functions.
//
// Traits supplies the per-callback details:
//   using Payload = ...;                  // arguments for one call; copyable
//   static const char *ResourceName();
//   static void Call(Napi::Env, Napi::Function, const Payload &);
//   static void SetError(const Payload &, const char *message);
//
// Call wraps the info, data chunks and vectors it passes in a
// DuckDBCallbackScope (see externals.h), so they throw once it returns.

// One in-flight call, allocated by the calling DuckDB thread and freed by it once
// the dispatch below has signalled.
template <typename Traits>
struct DuckDBThreadCallbackCall {
  typename Traits::Payload payload;
  std::condition_variable *cv;
  std::mutex *mutex;
  bool done;
};

// What to report for something thrown by a JS function: its message, if that is a
// non-empty string, or else the thrown value converted to a string. If that fails
// or is empty too, this is a fixed message. Messages end at the first NUL, because
// DuckDB takes them as C strings.
//
// The conversion can run JS. Whatever that throws is caught and cleared here.
inline std::string GetThrownMessage(const Napi::Error &error) {
  std::string message = error.Message().c_str();
  if (message.empty()) {
    try {
      message = error.Value().ToString().Utf8Value().c_str();
    } catch (...) {
      // For example a symbol, a toString that throws, or an env that is stopping.
    }
  }
  if (message.empty()) {
    message = "JS function failed without an error message";
  }
  return message;
}

// Calls the JS function, and reports what it throws through Traits::SetError.
// Called on the JS thread, with a handle scope open.
template <typename Traits>
void CallAndReportError(Napi::Env env, Napi::Function callback, const typename Traits::Payload &payload) {
  try {
    Traits::Call(env, callback, payload);
  } catch (const Napi::Error &error) {
    Traits::SetError(payload, GetThrownMessage(error).c_str());
  }
}

template <typename Traits>
void DuckDBThreadCallbackDispatch(Napi::Env env, Napi::Function callback, Napi::FunctionReference *,
                                  DuckDBThreadCallbackCall<Traits> *call) {
  // env is null when the thread-safe function is draining during teardown. The
  // JS function cannot run then, but the waiting DuckDB thread must still be
  // released, so the signalling below is unconditional.
  if (env != nullptr && callback != nullptr) {
    CallAndReportError<Traits>(env, callback, call->payload);
  }
  {
    // Signal while still holding the lock. The waiting thread frees this call
    // once it wakes, so notifying after releasing the lock would let it destroy
    // the condition variable before notify_one touches it.
    std::lock_guard<std::mutex> lock(*call->mutex);
    call->done = true;
    call->cv->notify_one();
  }
}

template <typename Traits>
class DuckDBThreadCallback {

public:

  // Its context is a reference to its JS function, for calling that directly. Node
  // finalizes the thread-safe function on the JS thread, which deletes the
  // reference, also when the env tears down.
  using TSFN = Napi::TypedThreadSafeFunction<Napi::FunctionReference, DuckDBThreadCallbackCall<Traits>,
                                             DuckDBThreadCallbackDispatch<Traits>>;

  explicit DuckDBThreadCallback(std::shared_ptr<NapiRefReaper> env_state_in)
    : env_state(std::move(env_state_in)) {}

  ~DuckDBThreadCallback() {
    Release();
  }

  DuckDBThreadCallback(const DuckDBThreadCallback &) = delete;
  DuckDBThreadCallback &operator=(const DuckDBThreadCallback &) = delete;

  bool IsSet() const {
    return bool(tsfn);
  }

  // Called on the JS thread.
  void Set(Napi::Env env, Napi::Function func) {
    Release();
    auto function_ref = std::make_unique<Napi::FunctionReference>(Napi::Persistent(func));
    tsfn = std::make_unique<TSFN>(TSFN::New(
      env, func, Traits::ResourceName(), 0, 1, function_ref.get(),
      [](Napi::Env, void *, Napi::FunctionReference *context) { delete context; }));
    function_ref.release(); // Now owned by the thread-safe function.
    tsfn->Unref(env); // Rule 1.
  }

  // Called on any thread. Returns once the JS function has run, or has failed to.
  void Invoke(typename Traits::Payload payload) {
    if (!tsfn) {
      return;
    }
    if (!env_state->EnvIsAlive()) {
      // Node has destroyed the thread-safe function (rule 2).
      Traits::SetError(payload, "JS function can't be called after its environment has stopped");
      return;
    }
    if (env_state->OnJSThread()) {
      InvokeDirectly(payload);
      return;
    }
    auto call = reinterpret_cast<DuckDBThreadCallbackCall<Traits>*>(duckdb_malloc(sizeof(DuckDBThreadCallbackCall<Traits>)));
    call->payload = payload;
    call->cv = new std::condition_variable;
    call->mutex = new std::mutex;
    call->done = false;
    // The "blocking" part of BlockingCall only waits for queue space, and the
    // queue is unlimited, so it never actually blocks. Waiting for the JS
    // function to run is the wait below.
    if (tsfn->BlockingCall(call) == napi_ok) {
      std::unique_lock<std::mutex> lock(*call->mutex);
      call->cv->wait(lock, [call] { return call->done; });
    } else {
      Traits::SetError(payload, "BlockingCall returned not ok");
    }
    delete call->cv;
    delete call->mutex;
    duckdb_free(call);
  }

private:

  // Called on the JS thread.
  void InvokeDirectly(const typename Traits::Payload &payload) {
    if (DuckDBFinalizerScope::Active()) {
      Traits::SetError(payload, "JS function can't be called during garbage collection");
      return;
    }
    auto function_ref = tsfn->GetContext();
    auto env = function_ref->Env();
    Napi::HandleScope handle_scope(env);
    CallAndReportError<Traits>(env, function_ref->Value(), payload);
  }

  void Release() {
    // Rule 2: after the env has begun tearing down, Node has already destroyed
    // this thread-safe function.
    if (tsfn && env_state && env_state->EnvIsAlive()) {
      tsfn->Release();
    }
    tsfn.reset();
  }

  std::shared_ptr<NapiRefReaper> env_state;
  std::unique_ptr<TSFN> tsfn;

};
