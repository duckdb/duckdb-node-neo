#pragma once

#include "bindings_config.h"
#include "duckdb.h"
#include <optional>
#include <string>
#include <vector>

// A set_config call, kept so that it can be made again on another native config.
struct duckdb_config_call {
  std::string name;
  std::string option;
  // What duckdb_set_config returned.
  duckdb_state state;
};

// A native config with the default duckdb_api value. Destroys the config when it
// goes out of scope; a database doesn't need its config after the open returns.
//
// Opening a database moves parts of the native config into the database, so use
// one for a single open.
class NativeConfig {

public:

  NativeConfig() = default;
  NativeConfig(const NativeConfig &) = delete;
  NativeConfig &operator=(const NativeConfig &) = delete;

  ~NativeConfig() {
    duckdb_destroy_config(&config_);
  }

  // Creates the native config, then makes the calls on it, in order. Call at most
  // once. Returns an error message, or nothing on success. Fails if a call doesn't
  // return the same state as it did before.
  std::optional<std::string> Create(const std::vector<duckdb_config_call> &calls = {}) {
    if (duckdb_create_config(&config_)) {
      return "Failed to create config";
    }
    // Can be overridden.
    if (duckdb_set_config(config_, "duckdb_api", DEFAULT_DUCKDB_API)) {
      return "Failed to set duckdb_api";
    }
    for (const auto &call : calls) {
      if (duckdb_set_config(config_, call.name.c_str(), call.option.c_str()) != call.state) {
        return "Failed to set config option \"" + call.name + "\" when opening the database";
      }
    }
    return std::nullopt;
  }

  duckdb_config Get() const {
    return config_;
  }

private:

  duckdb_config config_ = nullptr;

};
