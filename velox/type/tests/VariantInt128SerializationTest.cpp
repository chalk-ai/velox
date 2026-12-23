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

#include "velox/type/Variant.h"

#include <folly/json/json.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <string>
#include <utility>
#include <vector>

#include "velox/type/Type.h"

namespace facebook::velox::test {
namespace {

TEST(VariantInt128SerializationTest, usesExactDecimalText) {
  const std::vector<std::pair<int128_t, std::string>> cases = {
      {int128_t{1} << 100, "1267650600228229401496703205376"},
      {std::numeric_limits<int128_t>::min(),
       "-170141183460469231731687303715884105728"},
      {std::numeric_limits<int128_t>::max(),
       "170141183460469231731687303715884105727"},
  };

  for (const auto& [value, expected] : cases) {
    const auto variant = Variant::create<TypeKind::HUGEINT>(value);
    const auto serialized = variant.serialize();
    ASSERT_TRUE(serialized["value"].isString());
    EXPECT_EQ(serialized["value"].asString(), expected);
    EXPECT_EQ(Variant::create(serialized), variant);
    EXPECT_EQ(
        Variant::create(folly::parseJson(folly::toJson(serialized))), variant);
  }
}

TEST(VariantInt128SerializationTest, acceptsLegacyNumericPayload) {
  const folly::dynamic serialized = folly::dynamic::object("type", "HUGEINT")(
      "value", std::numeric_limits<int64_t>::min());
  const auto variant = Variant::create(serialized);
  EXPECT_EQ(
      variant.value<TypeKind::HUGEINT>(),
      static_cast<int128_t>(std::numeric_limits<int64_t>::min()));
}

} // namespace
} // namespace facebook::velox::test
