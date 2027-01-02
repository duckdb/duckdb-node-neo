#pragma once

#include "napi_setup.h"
#include <condition_variable>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <unordered_set>

// A call that another thread waits for the JS thread to run. Its state belongs to
// JSThreadCalls.
struct JSThreadCall {

  enum class State { Pending, Finished, Stopped };

  JSThreadCall() = default;
  JSThreadCall(const JSThreadCall &) = delete;
  JSThreadCall &operator=(const JSThreadCall &) = delete;
  virtual ~JSThreadCall() = default;

  // Called on the JS thread before a pending call stops, which can be while it
  // runs. The waiting thread may free the call's arguments once this returns.
  virtual void OnStop() = 0;

private:

  friend class JSThreadCalls;

  State state = State::Pending;
  std::condition_variable changed;

};

// The calls that other threads wait for the JS thread to run, for one env.
//
// When process.exit() or an uncaught exception ends the process, Node joins its
// thread pool on the JS thread. A pool thread that waits for the JS thread would
// then wait forever. Node emits 'exit' first, and the listener below stops all
// calls then, so that no thread waits for the JS thread anymore. Node doesn't emit
// it if an 'uncaughtException' handler throws, or for process.reallyExit().
//
// A call can be stopped while the JS thread runs it, for example if it is what
// called process.exit().
class JSThreadCalls {

public:

  // Called by the thread that is going to wait, before it hands the call to the JS
  // thread. Returns false if calls have stopped; the call must not be used then.
  bool Add(JSThreadCall &call) {
    std::lock_guard<std::mutex> lock(mutex);
    if (stopped) {
      return false;
    }
    calls.insert(&call);
    return true;
  }

  // Undoes Add, for a call that could not be handed to the JS thread.
  void Remove(JSThreadCall &call) {
    std::lock_guard<std::mutex> lock(mutex);
    calls.erase(&call);
  }

  // Called by the waiting thread. Returns whether the call finished; otherwise it
  // stopped, and the JS thread no longer uses its arguments.
  bool Wait(JSThreadCall &call) {
    std::unique_lock<std::mutex> lock(mutex);
    call.changed.wait(lock, [&call] { return call.state != JSThreadCall::State::Pending; });
    calls.erase(&call);
    return call.state == JSThreadCall::State::Finished;
  }

  // Called on the JS thread, which must not run a call that has stopped.
  bool IsPending(const JSThreadCall &call) {
    std::lock_guard<std::mutex> lock(mutex);
    return call.state == JSThreadCall::State::Pending;
  }

  // Called on the JS thread. Does nothing if the call has stopped.
  void Finish(JSThreadCall &call) {
    std::lock_guard<std::mutex> lock(mutex);
    Settle(call, JSThreadCall::State::Finished);
  }

  // Called on the JS thread. Does nothing if the call has finished.
  void Stop(JSThreadCall &call) {
    std::lock_guard<std::mutex> lock(mutex);
    Settle(call, JSThreadCall::State::Stopped);
  }

  // Called on the JS thread. Stops all calls, and any added later.
  void StopAll() {
    std::lock_guard<std::mutex> lock(mutex);
    stopped = true;
    for (auto call : calls) {
      Settle(*call, JSThreadCall::State::Stopped);
    }
  }

private:

  // Called with the mutex held.
  void Settle(JSThreadCall &call, JSThreadCall::State state) {
    if (call.state != JSThreadCall::State::Pending) {
      return;
    }
    if (state == JSThreadCall::State::Stopped) {
      call.OnStop();
    }
    call.state = state;
    call.changed.notify_one();
  }

  std::mutex mutex;
  bool stopped = false;
  std::unordered_set<JSThreadCall *> calls;

};

// Stops an env's calls when its process, or its Worker, emits 'exit'.
//
// Created, used and destroyed on the JS thread, before the env is gone.
class JSThreadCallsExitListener {

public:

  // Keeps the current process object, in case the global is replaced later.
  JSThreadCallsExitListener(Napi::Env env, std::shared_ptr<JSThreadCalls> calls)
    : listener(Napi::Persistent(Napi::Function::New(env, [calls](const Napi::CallbackInfo &) { calls->StopAll(); }))) {
    auto global_process = env.Global().Get("process");
    if (global_process.IsObject()) {
      process = Napi::Persistent(global_process.As<Napi::Object>());
    }
  }

  // Adds the listener, before any others. If it was added before, moves it there,
  // or adds it again if process.removeAllListeners removed it. Does nothing if that
  // fails, for example because the process object is a stub without these methods.
  //
  // Can run JS, such as a 'newListener' listener.
  void Add() {
    if (process.IsEmpty()) {
      return;
    }
    try {
      auto event = Napi::String::New(process.Env(), "exit");
      CallProcess("removeListener", { event, listener.Value() });
      // Make room for this listener if it would be the one to exceed the limit,
      // above which Node warns about a leak. No limit is 0.
      auto max_listeners = CallProcess("getMaxListeners", {}).ToNumber().DoubleValue();
      if (max_listeners > 0 && CallProcess("listenerCount", { event }).ToNumber().DoubleValue() == max_listeners) {
        CallProcess("setMaxListeners", { Napi::Number::New(process.Env(), max_listeners + 1) });
      }
      CallProcess("prependListener", { event, listener.Value() });
    } catch (const Napi::Error &) {
    }
  }

private:

  Napi::Value CallProcess(const char *method, const std::initializer_list<napi_value> &args) {
    return process.Get(method).As<Napi::Function>().Call(process.Value(), args);
  }

  Napi::FunctionReference listener;
  Napi::ObjectReference process;

};
