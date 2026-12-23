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

#include "velox/common/fuzzer/ConstrainedGenerators.h"

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>

#include "velox/type/HugeInt.h"
#include "velox/type/Type.h"

namespace facebook::velox::fuzzer::test {
namespace {

class FixedHugeIntInputGenerator final : public AbstractInputGenerator {
 public:
  explicit FixedHugeIntInputGenerator(int128_t value)
      : AbstractInputGenerator(0, HUGEINT(), nullptr, 0.0), value_{value} {}

  variant generate() override {
    return variant(value_);
  }

 private:
  const int128_t value_;
};

TEST(FuzzerInt128CompatibilityTest, rangeBeyondInt64) {
  const int128_t min = int128_t{1} << 100;
  const int128_t max = min + (int128_t{1} << 80);
  RangeConstrainedGenerator<int128_t> generator(0, HUGEINT(), 0.0, min, max);

  for (int i = 0; i < 1000; ++i) {
    const auto value = generator.generate().value<TypeKind::HUGEINT>();
    EXPECT_GE(value, min);
    EXPECT_LE(value, max);
    EXPECT_GT(value, std::numeric_limits<int64_t>::max());
  }
}

TEST(FuzzerInt128CompatibilityTest, castVarcharFormatting) {
  CastVarcharInputGenerator generator(0, VARCHAR(), 0.0, HUGEINT());
  const auto value = generator.generate().value<TypeKind::VARCHAR>();
  EXPECT_NO_THROW(HugeInt::parse(value));
}

TEST(FuzzerInt128CompatibilityTest, jsonRepresentation) {
  const int128_t value = (int128_t{1} << 100) + 123;
  JsonInputGenerator generator(
      0, VARCHAR(), 0.0, std::make_unique<FixedHugeIntInputGenerator>(value));

  const auto json = generator.generate().value<TypeKind::VARCHAR>();
  EXPECT_EQ(json, fmt::format("\"{}\"", value));
}

} // namespace
} // namespace facebook::velox::fuzzer::test
