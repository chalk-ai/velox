/*
 * Copyright (c) Facebook, Inc. and its affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <string>
#include <type_traits>
#include <vector>

#include <folly/CPortability.h>
#include <folly/container/F14Map.h>

#include "velox/common/base/Exceptions.h"
#include "velox/functions/Macros.h"
#include "velox/functions/lib/CheckedArithmetic.h"
#include "velox/type/SimpleFunctionApi.h"
#include "velox/type/StringView.h"
#include "velox/vector/TypeAliases.h"

namespace facebook::velox::functions {

/// Hash for varchar-keyed lookup tables. Keys of at most 12 bytes (the inlined
/// StringView case) are read as two 64-bit words and folded with one 128-bit
/// multiply; longer keys use the default StringView hash.
struct StringViewHasher {
  size_t operator()(const StringView& key) const {
    if (key.isInline()) {
      // Inline strings are zero-padded, so the 16 raw bytes (size, prefix and
      // inlined data) identify the contents.
      uint64_t words[2];
      std::memcpy(words, &key, sizeof(words));
      const unsigned __int128 product =
          static_cast<unsigned __int128>(words[0] ^ 0x9E3779B97F4A7C15ULL) *
          (words[1] ^ 0xC2B2AE3D27D4EB4FULL);
      return static_cast<size_t>(product) ^ static_cast<size_t>(product >> 64);
    }
    return std::hash<StringView>{}(key);
  }
};

/// Computes the dot product of two arrays.
/// The dot product is the sum of element-wise products of corresponding
/// elements. Both arrays must have the same length. If either array is null,
/// returns null. If arrays have different lengths, throws an error.
/// Null elements in arrays are treated as zero.
/// NaN values propagate through the computation (IEEE 754 behavior).
template <typename TExec, typename T>
struct DotProductFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  template <typename TOutput>
  FOLLY_ALWAYS_INLINE void call(
      TOutput& out,
      const arg_type<Array<T>>& array1,
      const arg_type<Array<T>>& array2) {
    const auto size1 = array1.size();
    const auto size2 = array2.size();

    VELOX_USER_CHECK_EQ(
        size1,
        size2,
        "dot_product requires arrays of equal length, but got {} and {}",
        size1,
        size2);

    TOutput sum = 0;
    for (vector_size_t i = 0; i < size1; ++i) {
      const auto& val1 = array1[i];
      const auto& val2 = array2[i];

      if (val1.has_value() && val2.has_value()) {
        if constexpr (std::is_same_v<TOutput, int64_t>) {
          auto product = checkedMultiply<TOutput>(
              static_cast<TOutput>(val1.value()),
              static_cast<TOutput>(val2.value()));
          sum = checkedPlus<TOutput>(sum, product);
        } else {
          sum += static_cast<TOutput>(val1.value()) *
              static_cast<TOutput>(val2.value());
        }
      }
    }
    out = sum;
  }
};

/// Computes the dot product of two maps.
/// For maps, the dot product is computed by multiplying values with matching
/// keys and summing the results. Keys present in only one map contribute zero
/// to the result. If either map is null, returns null.
/// Null values in maps are treated as zero.
///
/// A scoring query typically evaluates one entity against many candidates, so
/// one argument holds identical contents on every row while the other varies.
/// The function instance is driven one row at a time on a single thread, so it
/// keeps an owned copy of the repeated side together with its lookup table and
/// reuses the table while the next row's map has identical contents. Contents
/// are compared exactly (keys, values and null-ness), so a hash or fingerprint
/// collision can only cost a rebuild, never a wrong answer. A cached side that
/// is invalidated before it ever produced a hit backs off (doubling, capped at
/// 256 rows) before it may be cached again, so inputs whose contents change
/// every row do not pay a rebuild per row.
///
/// Which map is iterated and which is indexed depends on repetition, so the
/// summation order (and therefore the last bits of a floating-point result, and
/// the point at which an integer overflow is detected) can differ from a
/// size-based choice. Results for maps with duplicate keys are not defined.
template <typename TExec, typename K, typename V>
struct MapDotProductFunction {
  VELOX_DEFINE_FUNCTION_TYPES(TExec);

  // Integral keys keep the default hasher, which F14 treats as avalanching.
  using Hasher = std::conditional_t<
      std::is_same_v<K, Varchar>,
      StringViewHasher,
      folly::f14::DefaultHasher<arg_type<K>>>;

  template <typename TOutput>
  FOLLY_ALWAYS_INLINE void call(
      TOutput& out,
      const arg_type<Map<K, V>>& map1,
      const arg_type<Map<K, V>>& map2) {
    TOutput sum = 0;

    if (cache1_.matches(map1)) {
      ++cache1_.hits;
      probe(cache1_, map2, sum);
      out = sum;
      return;
    }
    if (cache2_.matches(map2)) {
      ++cache2_.hits;
      probe(cache2_, map1, sum);
      out = sum;
      return;
    }

    // A side is treated as the repeated one once its cheap fingerprint is seen
    // on two consecutive rows. Until then, and when both or neither side
    // repeats, index the smaller map as a one-off.
    const auto fp1 = fingerprint(map1);
    const auto fp2 = fingerprint(map2);
    bool repeat1 = fp1 == lastFingerprint1_;
    bool repeat2 = fp2 == lastFingerprint2_;
    repeat1 = cache1_.gate(repeat1);
    repeat2 = cache2_.gate(repeat2);
    lastFingerprint1_ = fp1;
    lastFingerprint2_ = fp2;

    if (repeat1 != repeat2) {
      if (repeat1) {
        cache1_.assign(map1);
        probe(cache1_, map2, sum);
      } else {
        cache2_.assign(map2);
        probe(cache2_, map1, sum);
      }
      out = sum;
      return;
    }

    // Build a lookup map from the smaller map for O(1) key lookup.
    // This reduces complexity from O(n*m) to O(n+m).
    const auto& smallMap = map1.size() <= map2.size() ? map1 : map2;
    const auto& largeMap = map1.size() <= map2.size() ? map2 : map1;

    folly::F14FastMap<arg_type<K>, arg_type<V>, Hasher> lookup;
    lookup.reserve(smallMap.size());
    for (const auto& [key, val] : smallMap) {
      if (val.has_value()) {
        lookup.emplace(key, val.value());
      }
    }

    // Iterate through the larger map and look up matching keys.
    for (const auto& [key, val] : largeMap) {
      if (!val.has_value()) {
        continue;
      }

      auto it = lookup.find(key);
      if (it != lookup.end()) {
        accumulate(sum, val.value(), it->second);
      }
    }

    out = sum;
  }

 private:
  template <typename TOutput>
  FOLLY_ALWAYS_INLINE static void
  accumulate(TOutput& sum, const arg_type<V>& a, const arg_type<V>& b) {
    if constexpr (std::is_same_v<TOutput, int64_t>) {
      auto product = checkedMultiply<TOutput>(
          static_cast<TOutput>(a), static_cast<TOutput>(b));
      sum = checkedPlus<TOutput>(sum, product);
    } else {
      sum += static_cast<TOutput>(a) * static_cast<TOutput>(b);
    }
  }

  // Owned copy of one map's contents plus a lookup table over its non-null
  // entries. Inlined StringViews are self-contained and compare with two
  // 64-bit loads; only keys longer than 12 bytes are copied, because the
  // input's string buffers need not outlive the batch.
  struct Cache {
    Cache() = default;
    // Entries and the table hold views into owned storage, so a copy would
    // dangle.
    Cache(const Cache&) = delete;
    Cache& operator=(const Cache&) = delete;

    using OwnedKey =
        std::conditional_t<std::is_same_v<K, Varchar>, StringView, K>;

    struct Entry {
      OwnedKey key;
      arg_type<V> value;
      bool hasValue;
    };

    bool valid{false};
    // Backoff: an assign() that was never hit before being invalidated doubles
    // the number of rows during which this side may not be cached again.
    uint32_t hits{0};
    uint32_t penalty{0};
    uint32_t cooldown{0};

    bool gate(bool repeat) {
      if (valid) {
        if (hits == 0) {
          penalty = std::min<uint32_t>(std::max<uint32_t>(1, penalty * 2), 256);
          cooldown = penalty;
          valid = false;
        } else {
          penalty = 0;
        }
      }
      if (cooldown > 0) {
        --cooldown;
        return false;
      }
      return repeat;
    }
    std::vector<Entry> entries;
    // Backing storage for long varchar keys; deque keeps addresses stable.
    std::deque<std::string> longKeys;
    folly::F14FastMap<arg_type<K>, arg_type<V>, Hasher> table;

    bool matches(const arg_type<Map<K, V>>& map) const {
      if (!valid || entries.size() != map.size()) {
        return false;
      }
      size_t i = 0;
      for (const auto& [key, val] : map) {
        const auto& e = entries[i++];
        if (e.hasValue != val.has_value() || !(e.key == key)) {
          return false;
        }
        // Bitwise comparison so NaN payloads and -0.0 compare as stored.
        if (e.hasValue) {
          const arg_type<V> v = val.value();
          if (std::memcmp(&e.value, &v, sizeof(v)) != 0) {
            return false;
          }
        }
      }
      return true;
    }

    void assign(const arg_type<Map<K, V>>& map) {
      valid = false;
      hits = 0;
      entries.clear();
      longKeys.clear();
      table.clear();
      entries.reserve(map.size());
      for (const auto& [key, val] : map) {
        OwnedKey owned;
        if constexpr (std::is_same_v<K, Varchar>) {
          if (key.isInline()) {
            owned = key;
          } else {
            longKeys.emplace_back(key.data(), key.size());
            owned = StringView(longKeys.back());
          }
        } else {
          owned = key;
        }
        entries.push_back(
            {owned,
             val.has_value() ? val.value() : arg_type<V>{},
             val.has_value()});
      }
      table.reserve(entries.size());
      for (const auto& e : entries) {
        if (e.hasValue) {
          table.emplace(e.key, e.value);
        }
      }
      valid = true;
    }
  };

  template <typename TOutput>
  FOLLY_ALWAYS_INLINE static void
  probe(const Cache& cache, const arg_type<Map<K, V>>& other, TOutput& sum) {
    for (const auto& [key, val] : other) {
      if (!val.has_value()) {
        continue;
      }
      auto it = cache.table.find(key);
      if (it != cache.table.end()) {
        accumulate(sum, val.value(), it->second);
      }
    }
  }

  // Size plus the first entry. Cheap and order-sensitive; used only to decide
  // whether a side looks repeated, never to decide equality.
  static size_t fingerprint(const arg_type<Map<K, V>>& map) {
    size_t h = map.size();
    for (const auto& [key, val] : map) {
      h = h * 1000003u ^ Hasher()(key);
      break;
    }
    return h;
  }

  Cache cache1_;
  Cache cache2_;
  size_t lastFingerprint1_{0};
  size_t lastFingerprint2_{0};
};

} // namespace facebook::velox::functions
