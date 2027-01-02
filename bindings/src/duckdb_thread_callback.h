#pragma once

#include "napi_setup.h"
#include "connection_interrupter.h"
#include "duckdb.h"
#include "externals.h"
#include "finalizer_scope.h"
#include "js_thread_calls.h"
#include "napi_ref_reaper.h"
#include <memory>
#include <optional>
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
// callback reports an error to DuckDB without calling the JS function. Once the
// process or Worker is exiting, a call from another thread does the same, and so
// does one that is waiting then (see js_thread_calls.h). An error alone doesn't
// always end a query: TRY(...) turns one into NULL. So these calls also interrupt
// the connection, if the caller passes one.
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
//   static void Call(Napi::Env, Napi::Function, const Payload &, const DuckDBCallbackScope &);
//   static void SetError(const Payload &, const char *message);
//
// Call creates the info, data chunks and vectors it passes with the given scope
// (see externals.h), so they throw once the call ends.

// One in-flight call from another thread. Owned by that thread and by the queue of
// the thread-safe function, because a stopped call can stay in the queue after the
// thread has moved on.
template <typename Traits>
struct DuckDBThreadCallbackCall : JSThreadCall {

  DuckDBThreadCallbackCall(const typename Traits::Payload &payload_in, std::shared_ptr<JSThreadCalls> calls_in)
    : payload(payload_in), calls(std::move(calls_in)) {}

  void OnStop() override {
    scope->ended = true;
  }

  const typename Traits::Payload payload;
  const std::shared_ptr<JSThreadCalls> calls;
  const std::shared_ptr<duckdb_callback_scope> scope = std::make_shared<duckdb_callback_scope>();
  // Set on the JS thread before the call finishes, if the JS function failed.
  std::optional<std::string> error;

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

// Calls the JS function. Returns what to report if it throws. Called on the JS
// thread, with a handle scope open.
template <typename Traits>
std::optional<std::string> CallJSFunction(Napi::Env env, Napi::Function callback, const typename Traits::Payload &payload,
                                          const std::shared_ptr<duckdb_callback_scope> &scope) {
  try {
    DuckDBCallbackScope callback_scope(scope);
    Traits::Call(env, callback, payload, callback_scope);
  } catch (const Napi::Error &error) {
    return GetThrownMessage(error);
  }
  return std::nullopt;
}

// The call can stop while the JS function runs, and the waiting thread then frees
// what the payload points to. So nothing here uses the payload after that; the
// waiting thread reports the error.
template <typename Traits>
void DuckDBThreadCallbackDispatch(Napi::Env env, Napi::Function callback, Napi::FunctionReference *,
                                  std::shared_ptr<DuckDBThreadCallbackCall<Traits>> *queued_call) {
  const auto call = std::move(*queued_call);
  delete queued_call;
  if (!call->calls->IsPending(*call)) {
    return;
  }
  // env is null when the thread-safe function is draining during teardown. The
  // JS function cannot run then, but the waiting DuckDB thread must still be
  // released.
  if (env == nullptr || callback == nullptr) {
    call->calls->Stop(*call);
    return;
  }
  call->error = CallJSFunction<Traits>(env, callback, call->payload, call->scope);
  call->calls->Finish(*call);
}

template <typename Traits>
class DuckDBThreadCallback {

public:

  // Its context is a reference to its JS function, for calling that directly. Node
  // finalizes the thread-safe function on the JS thread, which deletes the
  // reference, also when the env tears down.
  using TSFN = Napi::TypedThreadSafeFunction<Napi::FunctionReference, std::shared_ptr<DuckDBThreadCallbackCall<Traits>>,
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

  // Called on any thread. Returns once the JS function has run, or has failed to, or
  // once the process or Worker is exiting. In that last case, it interrupts what the
  // given connection is running; null means don't.
  void Invoke(typename Traits::Payload payload, DuckDBConnectionInterrupter *interrupter = nullptr) {
    if (!tsfn) {
      return;
    }
    if (!env_state->EnvIsAlive()) {
      // Node has destroyed the thread-safe function (rule 2).
      SetExitingError(payload, "JS function can't be called after its environment has stopped", interrupter);
      return;
    }
    if (env_state->OnJSThread()) {
      InvokeDirectly(payload);
      return;
    }
    const auto call = std::make_shared<Call>(payload, env_state->Calls());
    if (!call->calls->Add(*call)) {
      SetExitingError(payload, exiting_error, interrupter);
      return;
    }
    // The "blocking" part of BlockingCall only waits for queue space, and the
    // queue is unlimited, so it never actually blocks. Waiting for the JS
    // function to run is the wait below.
    auto queued_call = std::make_unique<std::shared_ptr<Call>>(call);
    if (tsfn->BlockingCall(queued_call.get()) != napi_ok) {
      call->calls->Remove(*call);
      // The queue has no limit, so this means that the env is stopping.
      SetExitingError(payload, "BlockingCall returned not ok", interrupter);
      return;
    }
    queued_call.release(); // Now owned by the queue.
    if (!call->calls->Wait(*call)) {
      SetExitingError(payload, exiting_error, interrupter);
    } else if (call->error) {
      Traits::SetError(payload, call->error->c_str());
    }
  }

private:

  using Call = DuckDBThreadCallbackCall<Traits>;

  static constexpr const char *exiting_error =
    "JS function can't be called from another thread while its process or Worker is exiting";

  static void SetExitingError(const typename Traits::Payload &payload, const char *message,
                              DuckDBConnectionInterrupter *interrupter) {
    Traits::SetError(payload, message);
    if (interrupter) {
      interrupter->Interrupt();
    }
  }

  // Called on the JS thread.
  void InvokeDirectly(const typename Traits::Payload &payload) {
    if (DuckDBFinalizerScope::Active()) {
      Traits::SetError(payload, "JS function can't be called during garbage collection");
      return;
    }
    auto function_ref = tsfn->GetContext();
    auto env = function_ref->Env();
    Napi::HandleScope handle_scope(env);
    auto error = CallJSFunction<Traits>(env, function_ref->Value(), payload, std::make_shared<duckdb_callback_scope>());
    if (error) {
      Traits::SetError(payload, error->c_str());
    }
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
