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

#include <gtest/gtest.h>
#include "velox/common/encode/Coding.h"
#include "velox/type/HugeInt.h"

#include <array>
#include <limits>

namespace facebook::velox::encode::test {

class ZigZagTest : public ::testing::Test {};

namespace {

const std::array<int128_t, 7> kInt128Values = {
    0,
    1,
    -1,
    std::numeric_limits<int128_t>::min(),
    std::numeric_limits<int128_t>::max(),
    int128_t{1} << 100,
    -(int128_t{1} << 100) + 123,
};

} // namespace

TEST_F(ZigZagTest, hugeInt) {
  for (const auto value : kInt128Values) {
    auto encoded = ZigZag::encodeInt128(value);
    EXPECT_EQ(value, ZigZag::decodeInt128(encoded));
  }
}

} // namespace facebook::velox::encode::test
