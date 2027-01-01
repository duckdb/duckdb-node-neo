#pragma once

// Single include site for napi.h so the node-addon-api configuration #defines
// below are guaranteed to precede it. Include this instead of napi.h directly.
#define NODE_ADDON_API_DISABLE_DEPRECATED
#define NODE_ADDON_API_REQUIRE_BASIC_FINALIZERS
#define NODE_API_NO_EXTERNAL_BUFFERS_ALLOWED
// Drops an error that can't be thrown because the env is stopping, instead of
// aborting the process.
#define NODE_API_SWALLOW_UNTHROWABLE_EXCEPTIONS
#include "napi.h"

// With version 10 or later, node-addon-api 8.8 aborts the process when JS throws
// null or undefined into the addon: Error::Value looks up a property on the
// thrown value, which leaves another exception pending.
#if NAPI_VERSION >= 10
#error "Before using Node-API 10 or later, check that JS throwing null or undefined can't abort the process"
#endif
