#pragma once

#include "napi_setup.h"
#include "duckdb.h"
#include <cmath>
#include <cstddef>
#include <limits>
#include <string>
#include <vector>

// Napi helpers

inline Napi::Reference<Napi::Value> MakeValueRef(Napi::Value value) {
  return value.IsUndefined()
    ? Napi::Reference<Napi::Value>() 
    : Napi::Reference<Napi::Value>::New(value, 1);
}

// Bounds reporting for accessors indexed by position

// An index past the end reaches the C API three ways, so which of these to use
// depends on what the accessor being wrapped does with one.
//
// Most report it in the return value -- a null handle, or DUCKDB_TYPE_INVALID
// -- either because duckdb.h says so or because testing shows it. Call the
// accessor, test what came back, and use ThrowIndexOutOfRange, which fetches
// the count only to build the message and so costs nothing when the call
// succeeds.
//
// Some give nothing to test. duckdb_enum_dictionary_value reads out of bounds
// and segfaults, and the struct and union accessors throw a C++ exception
// across the C boundary, which is only catchable while the runtimes match.
// Those need CheckIndexInRange before the call.
//
// So do the three whose sentinel is ambiguous: duckdb_prepared_statement_column_type
// and duckdb_param_type document INVALID for an out-of-range index, but also
// return it for a column whose type is still ambiguous and for a parameter
// that is not yet bound. duckdb_init_get_column_index returns 0, which is also
// the first result column.
//
// Parameters are numbered from one; columns and entries from zero.

inline void ThrowIndexOutOfRange(Napi::Env env, uint64_t index, uint64_t count, const char *what) {
  throw Napi::RangeError::New(env,
    std::string(what) + " index " + std::to_string(index) + " is out of range (count: " +
    std::to_string(count) + ")");
}

inline void CheckIndexInRange(Napi::Env env, uint64_t index, uint64_t count, const char *what) {
  if (index >= count) {
    ThrowIndexOutOfRange(env, index, count, what);
  }
}

inline void CheckOneBasedIndexInRange(Napi::Env env, uint64_t index, uint64_t count, const char *what) {
  if (index < 1 || index > count) {
    ThrowIndexOutOfRange(env, index, count, what);
  }
}

// Bounds checking for validity masks

// Call before handing a row index to any duckdb_validity_* function: they take
// the mask as a bare pointer and index into it unchecked. The Uint8Array holds
// eight rows per byte.
inline void CheckValidityRowInRange(Napi::Env env, const Napi::Uint8Array &mask, uint64_t row_index) {
  auto row_count = static_cast<uint64_t>(mask.ByteLength()) * 8;
  if (row_index >= row_count) {
    throw Napi::RangeError::New(env,
      "row index " + std::to_string(row_index) + " is out of range for a validity mask of " +
      std::to_string(mask.ByteLength()) + " bytes (" + std::to_string(row_count) + " rows)");
  }
}

// Throws unless offset + count <= limit, without overflowing.
inline void CheckByteRangeInBounds(Napi::Env env, uint64_t offset, uint64_t count, uint64_t limit, const char *message) {
  if (offset > limit || count > limit - offset) {
    throw Napi::RangeError::New(env, message);
  }
}

// Errors from binding a prepared statement parameter

// Call when a duckdb_bind_* function reports failure. The code alone says only
// that something failed, so this adds duckdb's own message, which names the
// parameter. Only valid on the failure path: after a successful bind the error
// still holds whatever failed before it.
inline void ThrowBindError(Napi::Env env, duckdb_prepared_statement prepared_statement,
                           const char *type_name) {
  std::string message = std::string("Failed to bind ") + type_name;
  auto error = duckdb_prepare_error(prepared_statement);
  if (error) {
    message += ": ";
    message += error;
  }
  throw Napi::Error::New(env, message);
}

// Errors reported as duckdb_error_data

// Throws duckdb's message from the error data, or fallback_message if there is
// none. Takes ownership of the error data. Error data read from an object (a
// file system or file handle) is only valid on the failure path: it stays set
// after later calls succeed, and some failures (invalid arguments) set none, so
// callers validate arguments first rather than report a stale message.
inline void ThrowErrorData(Napi::Env env, duckdb_error_data error_data, const char *fallback_message) {
  std::string message = fallback_message;
  if (duckdb_error_data_has_error(error_data)) {
    message = duckdb_error_data_message(error_data);
  }
  duckdb_destroy_error_data(&error_data);
  throw Napi::Error::New(env, message);
}

// Conversion from JS numbers to fixed-width integers

// Napi's Int32Value and Uint32Value implement the JS ToInt32 and ToUint32
// operations, which wrap out-of-range values modulo 2^32 and truncate fractional
// ones; Int64Value truncates and clamps. Using them would silently store a value,
// or address a row, other than the one the caller supplied, so convert through
// these instead, which throw a RangeError for any input that doesn't fit exactly.
// (The 64-bit BigInt conversions below reject in the same way, via their lossless
// flags.) The value_name names the offending argument or field in the error, as "micros
// out of int64 range" already does.
//
// For an idx_t argument:
// - Use GetNonNegativeSafeIntegerFromNumber for a position (an index, byte
//   offset or byte count) that is bounds-checked, here or by the C API, before
//   it is used, and for a value the C API only stores.
// - Use GetUInt32FromNumber for a size or capacity that the C API multiplies by
//   a row width to allocate, since it doesn't check that for overflow.
inline double GetIntegerInRangeFromNumber(Napi::Env env, Napi::Number number, double min, double max,
                                          const char *range_name, const char *value_name) {
  auto value = number.DoubleValue();
  if (!std::isfinite(value) || value != std::trunc(value)) {
    throw Napi::RangeError::New(env, std::string(value_name) + " is not an integer");
  }
  if (value < min || value > max) {
    throw Napi::RangeError::New(env, std::string(value_name) + " out of " + range_name + " range");
  }
  return value;
}

template <typename T>
inline T GetIntegerFromNumber(Napi::Env env, Napi::Number number, const char *type_name, const char *value_name) {
  return static_cast<T>(GetIntegerInRangeFromNumber(env, number,
    static_cast<double>(std::numeric_limits<T>::min()),
    static_cast<double>(std::numeric_limits<T>::max()), type_name, value_name));
}

inline int8_t GetInt8FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<int8_t>(env, number, "int8", value_name);
}

inline int16_t GetInt16FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<int16_t>(env, number, "int16", value_name);
}

inline int32_t GetInt32FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<int32_t>(env, number, "int32", value_name);
}

inline uint8_t GetUInt8FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<uint8_t>(env, number, "uint8", value_name);
}

inline uint16_t GetUInt16FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<uint16_t>(env, number, "uint16", value_name);
}

inline uint32_t GetUInt32FromNumber(Napi::Env env, Napi::Number number, const char *value_name = "number") {
  return GetIntegerFromNumber<uint32_t>(env, number, "uint32", value_name);
}

// 2^53 - 1, JS's Number.MAX_SAFE_INTEGER. Above it, a number may already have
// been rounded from the integer the caller wrote.
constexpr double MaxSafeInteger = 9007199254740991.0;

inline uint64_t GetNonNegativeSafeIntegerFromNumber(Napi::Env env, Napi::Number number,
                                                    const char *value_name = "number") {
  return static_cast<uint64_t>(
    GetIntegerInRangeFromNumber(env, number, 0, MaxSafeInteger, "non-negative safe integer", value_name));
}

// The parts of a TIME WITH TIME ZONE: up to 24:00:00, and up to 15:59:59 either
// side of UTC. DuckDB packs them into 40 and 24 bits without checking that they
// fit, so one out of range would change the other.
inline int64_t GetTimeTZMicrosFromNumber(Napi::Env env, Napi::Number number, const char *value_name) {
  return static_cast<int64_t>(
    GetIntegerInRangeFromNumber(env, number, 0, 86400000000.0, "TIME WITH TIME ZONE", value_name));
}

inline int32_t GetTimeTZOffsetFromNumber(Napi::Env env, Napi::Number number, const char *value_name) {
  return static_cast<int32_t>(
    GetIntegerInRangeFromNumber(env, number, -57599, 57599, "TIME WITH TIME ZONE", value_name));
}

// Conversion betweeen structs and objects

inline Napi::Object MakeDateObject(Napi::Env env, duckdb_date date) {
  auto date_obj = Napi::Object::New(env);
  date_obj.Set("days", Napi::Number::New(env, date.days));
  return date_obj;
}

inline duckdb_date GetDateFromObject(Napi::Env env, Napi::Object date_obj) {
  auto days = GetInt32FromNumber(env, date_obj.Get("days").As<Napi::Number>(), "days");
  return { days };
}

inline Napi::Object MakeDatePartsObject(Napi::Env env, duckdb_date_struct date_parts) {
  auto date_parts_obj = Napi::Object::New(env);
  date_parts_obj.Set("year", Napi::Number::New(env, date_parts.year));
  date_parts_obj.Set("month", Napi::Number::New(env, date_parts.month));
  date_parts_obj.Set("day", Napi::Number::New(env, date_parts.day));
  return date_parts_obj;
}

inline duckdb_date_struct GetDatePartsFromObject(Napi::Env env, Napi::Object date_parts_obj) {
  int32_t year = GetInt32FromNumber(env, date_parts_obj.Get("year").As<Napi::Number>(), "year");
  int8_t month = GetInt8FromNumber(env, date_parts_obj.Get("month").As<Napi::Number>(), "month");
  int8_t day = GetInt8FromNumber(env, date_parts_obj.Get("day").As<Napi::Number>(), "day");
  return { year, month, day };
}

inline Napi::Object MakeTimeObject(Napi::Env env, duckdb_time time) {
  auto time_obj = Napi::Object::New(env);
  time_obj.Set("micros", Napi::BigInt::New(env, time.micros));
  return time_obj;
}

inline duckdb_time GetTimeFromObject(Napi::Env env, Napi::Object time_obj) {
  bool lossless;
  auto micros = time_obj.Get("micros").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "micros out of int64 range");
  }
  return { micros };
}

inline Napi::Object MakeTimePartsObject(Napi::Env env, duckdb_time_struct time_parts) {
  auto time_parts_obj = Napi::Object::New(env);
  time_parts_obj.Set("hour", Napi::Number::New(env, time_parts.hour));
  time_parts_obj.Set("min", Napi::Number::New(env, time_parts.min));
  time_parts_obj.Set("sec", Napi::Number::New(env, time_parts.sec));
  time_parts_obj.Set("micros", Napi::Number::New(env, time_parts.micros));
  return time_parts_obj;
}

inline duckdb_time_struct GetTimePartsFromObject(Napi::Env env, Napi::Object time_parts_obj) {
  int8_t hour = GetInt8FromNumber(env, time_parts_obj.Get("hour").As<Napi::Number>(), "hour");
  int8_t min = GetInt8FromNumber(env, time_parts_obj.Get("min").As<Napi::Number>(), "min");
  int8_t sec = GetInt8FromNumber(env, time_parts_obj.Get("sec").As<Napi::Number>(), "sec");
  int32_t micros = GetInt32FromNumber(env, time_parts_obj.Get("micros").As<Napi::Number>(), "micros");
  return { hour, min, sec, micros };
}

inline Napi::Object MakeTimeNSObject(Napi::Env env, duckdb_time_ns time_ns) {
  auto time_ns_obj = Napi::Object::New(env);
  time_ns_obj.Set("nanos", Napi::BigInt::New(env, time_ns.nanos));
  return time_ns_obj;
}

inline duckdb_time_ns GetTimeNSFromObject(Napi::Env env, Napi::Object time_ns_obj) {
  bool lossless;
  auto nanos = time_ns_obj.Get("nanos").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "nanos out of int64 range");
  }
  return { nanos };
}

inline Napi::Object MakeTimeTZObject(Napi::Env env, duckdb_time_tz time_tz) {
  auto time_tz_obj = Napi::Object::New(env);
  time_tz_obj.Set("bits", Napi::BigInt::New(env, time_tz.bits));
  return time_tz_obj;
}

inline duckdb_time_tz GetTimeTZFromObject(Napi::Env env, Napi::Object time_tz_obj) {
  bool lossless;
  auto bits = time_tz_obj.Get("bits").As<Napi::BigInt>().Uint64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "bits out of uint64 range");
  }
  return { bits };
}

inline Napi::Object MakeTimeTZPartsObject(Napi::Env env, duckdb_time_tz_struct time_tz_parts) {
  auto time_tz_parts_obj = Napi::Object::New(env);
  time_tz_parts_obj.Set("time", MakeTimePartsObject(env, time_tz_parts.time));
  time_tz_parts_obj.Set("offset", Napi::Number::New(env, time_tz_parts.offset));
  return time_tz_parts_obj;
}

// GetTimeTZPartsFromObject not used

inline Napi::Object MakeTimestampObject(Napi::Env env, duckdb_timestamp timestamp) {
  auto timestamp_obj = Napi::Object::New(env);
  timestamp_obj.Set("micros", Napi::BigInt::New(env, timestamp.micros));
  return timestamp_obj;
}

inline duckdb_timestamp GetTimestampFromObject(Napi::Env env, Napi::Object timestamp_obj) {
  bool lossless;
  auto micros = timestamp_obj.Get("micros").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "micros out of int64 range");
  }
  return { micros };
}

inline Napi::Object MakeTimestampSecondsObject(Napi::Env env, duckdb_timestamp_s timestamp) {
  auto timestamp_s_obj = Napi::Object::New(env);
  timestamp_s_obj.Set("seconds", Napi::BigInt::New(env, timestamp.seconds));
  return timestamp_s_obj;
}

inline duckdb_timestamp_s GetTimestampSecondsFromObject(Napi::Env env, Napi::Object timestamp_s_obj) {
  bool lossless;
  auto seconds = timestamp_s_obj.Get("seconds").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "seconds out of int64 range");
  }
  return { seconds };
}

inline Napi::Object MakeTimestampMillisecondsObject(Napi::Env env, duckdb_timestamp_ms timestamp) {
  auto timestamp_ms_obj = Napi::Object::New(env);
  timestamp_ms_obj.Set("millis", Napi::BigInt::New(env, timestamp.millis));
  return timestamp_ms_obj;
}

inline duckdb_timestamp_ms GetTimestampMillisecondsFromObject(Napi::Env env, Napi::Object timestamp_ms_obj) {
  bool lossless;
  auto millis = timestamp_ms_obj.Get("millis").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "millis out of int64 range");
  }
  return { millis };
}

inline Napi::Object MakeTimestampNanosecondsObject(Napi::Env env, duckdb_timestamp_ns timestamp) {
  auto timestamp_ns_obj = Napi::Object::New(env);
  timestamp_ns_obj.Set("nanos", Napi::BigInt::New(env, timestamp.nanos));
  return timestamp_ns_obj;
}

inline duckdb_timestamp_ns GetTimestampNanosecondsFromObject(Napi::Env env, Napi::Object timestamp_ns_obj) {
  bool lossless;
  auto nanos = timestamp_ns_obj.Get("nanos").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "nanos out of int64 range");
  }
  return { nanos };
}

inline Napi::Object MakeTimestampPartsObject(Napi::Env env, duckdb_timestamp_struct timestamp_parts) {
  auto timestamp_parts_obj = Napi::Object::New(env);
  timestamp_parts_obj.Set("date", MakeDatePartsObject(env, timestamp_parts.date));
  timestamp_parts_obj.Set("time", MakeTimePartsObject(env, timestamp_parts.time));
  return timestamp_parts_obj;
}

inline duckdb_timestamp_struct GetTimestampPartsFromObject(Napi::Env env, Napi::Object timestamp_parts_obj) {
  auto date = GetDatePartsFromObject(env, timestamp_parts_obj.Get("date").As<Napi::Object>());
  auto time = GetTimePartsFromObject(env, timestamp_parts_obj.Get("time").As<Napi::Object>());
  return { date, time };
}

inline Napi::Object MakeIntervalObject(Napi::Env env, duckdb_interval interval) {
  auto interval_obj = Napi::Object::New(env);
  interval_obj.Set("months", Napi::Number::New(env, interval.months));
  interval_obj.Set("days", Napi::Number::New(env, interval.days));
  interval_obj.Set("micros", Napi::BigInt::New(env, interval.micros));
  return interval_obj;
}

inline duckdb_interval GetIntervalFromObject(Napi::Env env, Napi::Object interval_obj) {
  int32_t months = GetInt32FromNumber(env, interval_obj.Get("months").As<Napi::Number>(), "months");
  int32_t days = GetInt32FromNumber(env, interval_obj.Get("days").As<Napi::Number>(), "days");
  bool lossless;
  int64_t micros = interval_obj.Get("micros").As<Napi::BigInt>().Int64Value(&lossless);
  if (!lossless) {
    throw Napi::Error::New(env, "micros out of int64 range");
  }
  return { months, days, micros };
}

inline duckdb_hugeint GetHugeIntFromBigInt(Napi::Env env, Napi::BigInt bigint) {
  int sign_bit;
  size_t word_count = 2;
  uint64_t words[2];
  bigint.ToWords(&sign_bit, &word_count, words);
  if (word_count > 2) {
    throw Napi::RangeError::New(env, "bigint out of hugeint range");
  }
  bool carry = false;
  uint64_t lower;
  if (word_count > 0) {
    lower = words[0];
    if (sign_bit) {
      lower = ~lower + 1;
      carry = lower == 0;
    }
  } else {
    lower = 0;
  }
  uint64_t upper;
  if (word_count > 1) {
    upper = words[1];
    if (sign_bit) {
      upper = ~upper;
      if (carry) {
        upper += 1;
      }
    }
  } else {
    if (word_count > 0 && sign_bit) {
      upper = -1;
    } else {
      upper = 0;
    }
  }
  // Two words hold magnitudes up to 2^128 - 1. One too large for a hugeint
  // changes sign when converted to two's complement.
  if ((int64_t(upper) < 0) != (sign_bit != 0)) {
    throw Napi::RangeError::New(env, "bigint out of hugeint range");
  }
  return { lower, int64_t(upper) };
}

inline Napi::BigInt MakeBigIntFromHugeInt(Napi::Env env, duckdb_hugeint hugeint) {
  int sign_bit = hugeint.upper < 0 ? 1 : 0;
  // Negate in unsigned arithmetic, where the magnitude of the minimum fits.
  uint64_t words[2] = { hugeint.lower, uint64_t(hugeint.upper) };
  if (sign_bit) {
    words[0] = ~words[0] + 1;
    words[1] = ~words[1] + (words[0] == 0 ? 1 : 0);
  }
  return Napi::BigInt::New(env, sign_bit, 2, words);
}

inline duckdb_uhugeint GetUHugeIntFromBigInt(Napi::Env env, Napi::BigInt bigint) {
  int sign_bit;
  size_t word_count = 2;
  uint64_t words[2];
  bigint.ToWords(&sign_bit, &word_count, words);
  if (word_count > 2 || sign_bit) {
    throw Napi::Error::New(env, "bigint out of uhugeint range");
  }
  uint64_t lower = word_count > 0 ? words[0] : 0;
  uint64_t upper = word_count > 1 ? words[1] : 0;
  return { lower, upper };
}

inline Napi::BigInt MakeBigIntFromUHugeInt(Napi::Env env, duckdb_uhugeint uhugeint) {
  int sign_bit = 0;
  size_t word_count = 2;
  uint64_t words[2];
  words[0] = uhugeint.lower;
  words[1] = uhugeint.upper;
  return Napi::BigInt::New(env, sign_bit, word_count, words);
}

// Returns the magnitude in the form DuckDB stores and compares: big-endian, with
// no leading zero bytes, and one zero byte for zero. Free data with duckdb_free.
inline duckdb_bignum GetBigNumFromBigInt(Napi::Env env, Napi::BigInt bigint) {
  int sign_bit = 0;
  size_t word_count = bigint.WordCount();
  // Zero has no words.
  std::vector<uint64_t> words(word_count > 0 ? word_count : 1);
  if (word_count > 0) {
    bigint.ToWords(&sign_bit, &word_count, words.data());
  }
  auto byte_at = [&words](size_t i) { return static_cast<uint8_t>(words[i / 8] >> (8 * (i % 8))); };
  size_t size = words.size() * 8;
  while (size > 1 && byte_at(size - 1) == 0) {
    size--;
  }
  uint8_t *data = static_cast<uint8_t*>(duckdb_malloc(size));
  for (size_t i = 0; i < size; i++) {
    data[size - 1 - i] = byte_at(i);
  }
  return { data, size, bool(sign_bit) };
}

inline Napi::BigInt MakeBigIntFromBigNum(Napi::Env env, duckdb_bignum bignum) {
  // The size is in bytes, and needn't be a whole number of words.
  std::vector<uint64_t> words(bignum.size / 8 + 1);
  for (size_t i = 0; i < bignum.size; i++) {
    words[i / 8] |= static_cast<uint64_t>(bignum.data[bignum.size - 1 - i]) << (8 * (i % 8));
  }
  return Napi::BigInt::New(env, bignum.is_negative ? 1 : 0, words.size(), words.data());
}

inline Napi::Object MakeDecimalObject(Napi::Env env, duckdb_decimal decimal) {
  auto decimal_obj = Napi::Object::New(env);
  decimal_obj.Set("width", Napi::Number::New(env, decimal.width));
  decimal_obj.Set("scale", Napi::Number::New(env, decimal.scale));
  decimal_obj.Set("value", MakeBigIntFromHugeInt(env, decimal.value));
  return decimal_obj;
}

inline duckdb_decimal GetDecimalFromObject(Napi::Env env, Napi::Object decimal_obj) {
  uint8_t width = GetUInt8FromNumber(env, decimal_obj.Get("width").As<Napi::Number>(), "width");
  uint8_t scale = GetUInt8FromNumber(env, decimal_obj.Get("scale").As<Napi::Number>(), "scale");
  auto value = GetHugeIntFromBigInt(env, decimal_obj.Get("value").As<Napi::BigInt>());
  return { width, scale, value };
}

// Call before handing a decimal to DuckDB to store. It doesn't check them: a
// value too big for the width is stored as it is or wraps around, and reading
// one with an invalid width or scale can crash.
inline void CheckDecimalInRange(Napi::Env env, duckdb_decimal decimal) {
  constexpr uint8_t max_width = 38;
  if (decimal.width < 1 || decimal.width > max_width) {
    throw Napi::RangeError::New(env, "width out of DECIMAL range");
  }
  if (decimal.scale > decimal.width) {
    throw Napi::RangeError::New(env, "scale out of DECIMAL(" + std::to_string(decimal.width) + ") range");
  }
  uint64_t lower = decimal.value.lower;
  uint64_t upper = uint64_t(decimal.value.upper);
  if (decimal.value.upper < 0) {
    lower = ~lower + 1;
    upper = ~upper + (lower == 0 ? 1 : 0);
  }
  // 10^width, which is less than 2^127. Each step adds 8 and 2 times the last.
  uint64_t limit_lower = 1;
  uint64_t limit_upper = 0;
  for (uint8_t i = 0; i < decimal.width; i++) {
    uint64_t lower_times_8 = limit_lower << 3;
    uint64_t upper_times_10 = (limit_upper << 3 | limit_lower >> 61) + (limit_upper << 1 | limit_lower >> 63);
    limit_lower = lower_times_8 + (limit_lower << 1);
    limit_upper = upper_times_10 + (limit_lower < lower_times_8 ? 1 : 0);
  }
  if (upper > limit_upper || (upper == limit_upper && lower >= limit_lower)) {
    throw Napi::RangeError::New(env, "value out of DECIMAL(" + std::to_string(decimal.width) + ", " +
      std::to_string(decimal.scale) + ") range");
  }
}
