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

#include "velox/dwio/parquet/reader/RleBpDataDecoder.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "velox/dwio/parquet/common/RleEncodingInternal.h"
#include "velox/type/HugeInt.h"
#include "velox/vector/TypeAliases.h"

namespace facebook::velox::parquet::test {
namespace {

class Int128Visitor {
 public:
  using DataType = int128_t;
  static constexpr bool dense = false;

  Int128Visitor(
      const std::vector<vector_size_t>* rows,
      std::vector<int128_t>* output)
      : rows_{rows->data()},
        numRows_{static_cast<vector_size_t>(rows->size())},
        output_{output} {}

  bool allowNulls() const {
    return false;
  }

  vector_size_t start() const {
    return rows_[0];
  }

  vector_size_t process(int64_t value, bool& atEnd) {
    output_->push_back(static_cast<int128_t>(value));
    const auto previous = rows_[rowIndex_++];
    if (rowIndex_ == numRows_) {
      atEnd = true;
      return 0;
    }
    return rows_[rowIndex_] - previous - 1;
  }

  vector_size_t processNull(bool& /*atEnd*/) {
    return 0;
  }

  vector_size_t checkAndSkipNulls(
      const uint64_t* /*nulls*/,
      vector_size_t& /*current*/,
      bool& /*atEnd*/) {
    return 0;
  }

 private:
  const vector_size_t* rows_;
  vector_size_t numRows_;
  vector_size_t rowIndex_{0};
  std::vector<int128_t>* output_;
};

TEST(RleBpDataDecoderInt128Test, decodesSelectedRows) {
  constexpr uint8_t kBitWidth = 63;
  const std::vector<uint64_t> input = {
      0,
      1,
      7,
      (uint64_t{1} << 40) + 3,
      19,
      (uint64_t{1} << 55) + 5,
      31,
      (uint64_t{1} << 62) - 1,
      43,
      (uint64_t{1} << 48) + 11,
      59,
      61,
      67,
      71,
      73,
      79,
  };
  const auto capacity = RleEncoder::MaxBufferSize(kBitWidth, input.size()) +
      RleEncoder::MinBufferSize(kBitWidth);
  std::vector<uint8_t> encoded(capacity);
  RleEncoder encoder(encoded.data(), encoded.size(), kBitWidth);
  for (const auto value : input) {
    ASSERT_TRUE(encoder.Put(value));
  }
  const auto encodedSize = encoder.Flush();

  const std::vector<vector_size_t> rows = {0, 3, 5, 7, 8, 12, 15};
  std::vector<int128_t> output;
  Int128Visitor visitor(&rows, &output);

  RleBpDataDecoder decoder(
      reinterpret_cast<const char*>(encoded.data()),
      reinterpret_cast<const char*>(encoded.data() + encodedSize),
      kBitWidth);
  decoder.readWithVisitor<false>(nullptr, visitor);

  ASSERT_EQ(output.size(), rows.size());
  for (auto i = 0; i < rows.size(); ++i) {
    EXPECT_EQ(output[i], static_cast<int128_t>(input[rows[i]]));
  }
}

} // namespace
} // namespace facebook::velox::parquet::test
