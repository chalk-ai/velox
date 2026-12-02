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

#include <cmath>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/prestosql/tests/utils/FunctionBaseTest.h"
#include "velox/type/StringView.h"

using namespace facebook::velox;
using namespace facebook::velox::test;

namespace facebook::velox::functions {
namespace {

class DotProductTest : public test::FunctionBaseTest {
 protected:
  template <typename T>
  using expected_t = std::conditional_t<std::is_integral_v<T>, int64_t, double>;

  template <typename T>
  void testDotProduct(
      const std::vector<std::vector<T>>& array1,
      const std::vector<std::vector<T>>& array2,
      const std::vector<std::optional<expected_t<T>>>& expected) {
    auto inputArray1 = makeArrayVector<T>(array1);
    auto inputArray2 = makeArrayVector<T>(array2);
    auto result = evaluate(
        "dot_product(c0, c1)", makeRowVector({inputArray1, inputArray2}));
    auto expectedVector = makeNullableFlatVector<expected_t<T>>(expected);
    assertEqualVectors(expectedVector, result);
  }
};

TEST_F(DotProductTest, integerArrays) {
  testDotProduct<int32_t>(
      {{1, 2, 3}, {4, 5, 6}},
      {{4, 5, 6}, {1, 2, 3}},
      {32, 32}); // 1*4 + 2*5 + 3*6 = 32
}

TEST_F(DotProductTest, bigintArrays) {
  testDotProduct<int64_t>(
      {{1, 2, 3, 4, 5}},
      {{5, 4, 3, 2, 1}},
      {35}); // 1*5 + 2*4 + 3*3 + 4*2 + 5*1 = 35
}

TEST_F(DotProductTest, doubleArrays) {
  testDotProduct<double>(
      {{1.5, 2.5, 3.5}},
      {{2.0, 3.0, 4.0}},
      {24.5}); // 1.5*2 + 2.5*3 + 3.5*4 = 3 + 7.5 + 14 = 24.5
}

TEST_F(DotProductTest, emptyArrays) {
  testDotProduct<int32_t>({{}}, {{}}, {0}); // Empty arrays should return 0
}

TEST_F(DotProductTest, singleElement) {
  testDotProduct<int32_t>({{5}}, {{7}}, {35}); // 5*7 = 35
}

TEST_F(DotProductTest, negativeNumbers) {
  testDotProduct<int32_t>(
      {{-1, -2, -3}}, {{4, 5, 6}}, {-32}); // (-1)*4 + (-2)*5 + (-3)*6 = -32
}

TEST_F(DotProductTest, mixedSigns) {
  testDotProduct<int32_t>(
      {{1, -2, 3}},
      {{-4, 5, -6}},
      {-32}); // 1*(-4) + (-2)*5 + 3*(-6) = -4 - 10 - 18 = -32
}

TEST_F(DotProductTest, zeros) {
  testDotProduct<int32_t>(
      {{0, 0, 0}}, {{1, 2, 3}}, {0}); // All zeros in one array
}

TEST_F(DotProductTest, nullElementsInArrays) {
  // Null elements should be treated as zero
  auto array1 = makeNullableArrayVector<int32_t>({
      {1, std::nullopt, 3},
      {std::nullopt, 2, std::nullopt},
  });
  auto array2 = makeNullableArrayVector<int32_t>({
      {4, 5, 6},
      {1, 2, 3},
  });

  auto result =
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2}));
  // Row 0: 1*4 + 0*5 + 3*6 = 4 + 0 + 18 = 22
  // Row 1: 0*1 + 2*2 + 0*3 = 0 + 4 + 0 = 4
  auto expected = makeFlatVector<int64_t>({22, 4});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, nullArguments) {
  // Test when either argument is null
  auto array = makeArrayVector<int32_t>({{1, 2, 3}});
  auto nullArray = BaseVector::createNullConstant(ARRAY(INTEGER()), 1, pool());

  // Test null first array
  auto result1 =
      evaluate("dot_product(c0, c1)", makeRowVector({nullArray, array}));
  auto expected1 = BaseVector::createNullConstant(BIGINT(), 1, pool());
  assertEqualVectors(expected1, result1);

  // Test null second array
  auto result2 =
      evaluate("dot_product(c0, c1)", makeRowVector({array, nullArray}));
  auto expected2 = BaseVector::createNullConstant(BIGINT(), 1, pool());
  assertEqualVectors(expected2, result2);
}

TEST_F(DotProductTest, mismatchedLengthsThrows) {
  auto array1 = makeArrayVector<int32_t>({{1, 2, 3}});
  auto array2 = makeArrayVector<int32_t>({{1, 2}}); // Different length

  VELOX_ASSERT_THROW(
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2})),
      "dot_product requires arrays of equal length");
}

TEST_F(DotProductTest, largeArrays) {
  // Test with larger arrays
  std::vector<int32_t> arr1(100);
  std::vector<int32_t> arr2(100);
  int64_t expectedResult = 0;
  for (int i = 0; i < 100; ++i) {
    arr1[i] = i + 1;
    arr2[i] = i + 1;
    expectedResult += static_cast<int64_t>(i + 1) * (i + 1);
  }
  testDotProduct<int32_t>({arr1}, {arr2}, {expectedResult});
}

TEST_F(DotProductTest, int8Arrays) {
  testDotProduct<int8_t>({{1, 2, 3}}, {{4, 5, 6}}, {32});
}

TEST_F(DotProductTest, int16Arrays) {
  testDotProduct<int16_t>(
      {{100, 200, 300}},
      {{4, 5, 6}},
      {3200}); // 100*4 + 200*5 + 300*6 = 400 + 1000 + 1800 = 3200
}

TEST_F(DotProductTest, integerOverflow) {
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  auto array1 = makeArrayVector<int64_t>({{kMax, 1}});
  auto array2 = makeArrayVector<int64_t>({{2, 1}});

  VELOX_ASSERT_THROW(
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2})), "");
}

TEST_F(DotProductTest, integerOverflowOnSum) {
  constexpr auto kMax = std::numeric_limits<int64_t>::max();
  auto array1 = makeArrayVector<int64_t>({{kMax, 1}});
  auto array2 = makeArrayVector<int64_t>({{1, 1}});

  VELOX_ASSERT_THROW(
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2})), "");
}

TEST_F(DotProductTest, int32Overflow) {
  constexpr auto kMax = std::numeric_limits<int32_t>::max();
  // int32 max * int32 max fits in int64, so this should succeed.
  testDotProduct<int32_t>(
      {{kMax}}, {{kMax}}, {static_cast<int64_t>(kMax) * kMax});
}

TEST_F(DotProductTest, doubleNaN) {
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();

  auto array1 = makeArrayVector<double>({{kNaN, 1.0}});
  auto array2 = makeArrayVector<double>({{1.0, 2.0}});

  auto result =
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2}));
  auto flatResult = result->as<SimpleVector<double>>();
  ASSERT_TRUE(std::isnan(flatResult->valueAt(0)));
}

TEST_F(DotProductTest, doubleNaNBothArrays) {
  constexpr auto kNaN = std::numeric_limits<double>::quiet_NaN();

  auto array1 = makeArrayVector<double>({{kNaN}});
  auto array2 = makeArrayVector<double>({{kNaN}});

  auto result =
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2}));
  auto flatResult = result->as<SimpleVector<double>>();
  ASSERT_TRUE(std::isnan(flatResult->valueAt(0)));
}

TEST_F(DotProductTest, doubleInfTimesZero) {
  constexpr auto kInf = std::numeric_limits<double>::infinity();

  auto array1 = makeArrayVector<double>({{kInf}});
  auto array2 = makeArrayVector<double>({{0.0}});

  // inf * 0 = NaN per IEEE 754.
  auto result =
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2}));
  auto flatResult = result->as<SimpleVector<double>>();
  ASSERT_TRUE(std::isnan(flatResult->valueAt(0)));
}

TEST_F(DotProductTest, doubleNegativeInfTimesNegativeZero) {
  constexpr auto kNegInf = -std::numeric_limits<double>::infinity();

  auto array1 = makeArrayVector<double>({{kNegInf}});
  auto array2 = makeArrayVector<double>({{-0.0}});

  // -inf * -0 = NaN per IEEE 754.
  auto result =
      evaluate("dot_product(c0, c1)", makeRowVector({array1, array2}));
  auto flatResult = result->as<SimpleVector<double>>();
  ASSERT_TRUE(std::isnan(flatResult->valueAt(0)));
}

TEST_F(DotProductTest, doubleInfTimesInf) {
  constexpr auto kInf = std::numeric_limits<double>::infinity();

  // inf * inf = inf.
  testDotProduct<double>({{kInf}}, {{kInf}}, {kInf});

  // inf * -inf = -inf.
  testDotProduct<double>({{kInf}}, {{-kInf}}, {-kInf});
}

TEST_F(DotProductTest, doubleOverflow) {
  constexpr auto kMax = std::numeric_limits<double>::max();
  constexpr auto kInf = std::numeric_limits<double>::infinity();
  // max + max = inf (overflow to infinity for doubles).
  testDotProduct<double>({{kMax, kMax}}, {{1.0, 1.0}}, {kInf});
}

TEST_F(DotProductTest, mapIntegerKeys) {
  auto map1 = makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
      {{1, 5}, {3, 15}},
  });
  auto map2 = makeMapVector<int32_t, int64_t>({
      {{1, 3}, {2, 4}},
      {{1, 2}, {2, 4}},
  });

  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  // Row 0: 10*3 + 20*4 = 30 + 80 = 110
  // Row 1: 5*2 = 10 (key 3 not in map2, key 2 not in map1)
  auto expected = makeFlatVector<int64_t>({110, 10});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, mapVarcharKeys) {
  auto map1 = makeMapVector<StringView, double>({
      {{"a", 1.0}, {"b", 2.0}},
      {{"x", 5.0}, {"y", 10.0}},
  });
  auto map2 = makeMapVector<StringView, double>({
      {{"a", 3.0}, {"c", 4.0}},
      {{"y", 2.0}, {"z", 3.0}},
  });

  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  // Row 0: 1.0*3.0 = 3.0 (only 'a' matches)
  // Row 1: 10.0*2.0 = 20.0 (only 'y' matches)
  auto expected = makeFlatVector<double>({3.0, 20.0});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, mapNoMatchingKeys) {
  auto map1 = makeMapVector<int32_t, int64_t>({
      {{1, 10}, {2, 20}},
  });
  auto map2 = makeMapVector<int32_t, int64_t>({
      {{3, 30}, {4, 40}},
  });

  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  // No matching keys, result should be 0
  auto expected = makeFlatVector<int64_t>({0});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, mapEmptyMaps) {
  auto map1 = makeMapVector<int32_t, int64_t>({
      {},
  });
  auto map2 = makeMapVector<int32_t, int64_t>({
      {},
  });

  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  auto expected = makeFlatVector<int64_t>({0});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, mapNullValues) {
  // Null values in maps should be treated as zero
  auto map1 = makeNullableMapVector<int32_t, int64_t>({
      {{{1, 10}, {2, std::nullopt}}},
  });
  auto map2 = makeNullableMapVector<int32_t, int64_t>({
      {{{1, 3}, {2, 4}}},
  });

  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  // Key 1: 10*3 = 30, Key 2: null*4 = 0 (null treated as zero)
  auto expected = makeFlatVector<int64_t>({30});
  assertEqualVectors(expected, result);
}

TEST_F(DotProductTest, mapVarcharKeyLengths) {
  // Keys at and around the 12-byte inline limit, empty keys, and long keys,
  // with the same keys on both sides in different orders and some keys on one
  // side only.
  const std::vector<std::string> keys = {
      "",
      "a",
      "ab",
      "abcdefghijk",
      "abcdefghijkl",
      "abcdefghijklm",
      "abcdefghijkl2",
      "a_considerably_longer_key_than_twelve_bytes",
      "a_considerably_longer_key_than_twelve_bytez"};
  using Entries = std::vector<std::pair<StringView, std::optional<double>>>;
  Entries a;
  Entries b;
  double expected = 0;
  for (size_t i = 0; i < keys.size(); ++i) {
    a.emplace_back(StringView(keys[i]), 1.0 + i);
  }
  for (size_t i = keys.size(); i-- > 0;) {
    // Skip one key so that it is present on one side only.
    if (i == 4) {
      continue;
    }
    b.emplace_back(StringView(keys[i]), 0.5 * (i + 1));
    expected += (1.0 + i) * 0.5 * (i + 1);
  }
  auto result = evaluate(
      "dot_product(c0, c1)",
      makeRowVector(
          {makeMapVector<StringView, double>({a, b}),
           makeMapVector<StringView, double>({b, a})}));
  assertEqualVectors(makeFlatVector<double>({expected, expected}), result);
}

// The map overload reuses a lookup table across rows when one argument repeats.
// These cases exercise every reuse and invalidation path against a brute-force
// reference: repeated first arg, repeated second arg, a repeated side whose
// first entry stays fixed while a later key or value changes, and both sides
// repeating.
namespace {
using StrMap = std::vector<std::pair<std::string, std::optional<double>>>;

double referenceDot(const StrMap& a, const StrMap& b) {
  double sum = 0;
  for (const auto& [ka, va] : a) {
    if (!va.has_value()) {
      continue;
    }
    for (const auto& [kb, vb] : b) {
      if (ka == kb && vb.has_value()) {
        sum += *va * *vb;
      }
    }
  }
  return sum;
}
} // namespace

TEST_F(DotProductTest, mapRepeatedSideReuse) {
  const StrMap repeated = {
      {"a", 1.0},
      {"b", 2.0},
      {"c", 3.0},
      {"d", std::nullopt},
      {"a_key_longer_than_twelve_bytes", 4.0}};
  const StrMap repeatedChangedValue = {{"a", 1.0}, {"b", 2.5}, {"c", 3.0}};
  const StrMap repeatedChangedKey = {{"a", 1.0}, {"b", 2.0}, {"z", 3.0}};
  const std::vector<StrMap> varying = {
      {{"a", 10.0}, {"b", 20.0}, {"a_key_longer_than_twelve_bytes", 2.0}},
      {{"c", 5.0}, {"d", 7.0}, {"q", 1.0}},
      {},
      {{"b", std::nullopt}, {"c", 4.0}},
      {{"a", 1.0},
       {"b", 1.0},
       {"c", 1.0},
       {"d", 1.0},
       {"a_key_longer_than_twelve_bytes", 3.0}},
      {{"z", 2.0}, {"a", -3.0}},
  };

  auto build = [&](const std::vector<StrMap>& rows) {
    std::vector<std::optional<
        std::vector<std::pair<StringView, std::optional<double>>>>>
        v;
    for (const auto& r : rows) {
      v.emplace_back(
          std::vector<std::pair<StringView, std::optional<double>>>{});
      for (const auto& [k, x] : r) {
        v.back()->emplace_back(StringView(k), x);
      }
    }
    return makeNullableMapVector<StringView, double>(v);
  };

  auto check = [&](const std::vector<StrMap>& left,
                   const std::vector<StrMap>& right) {
    auto result = evaluate(
        "dot_product(c0, c1)", makeRowVector({build(left), build(right)}));
    std::vector<double> expected;
    for (size_t i = 0; i < left.size(); ++i) {
      expected.push_back(referenceDot(left[i], right[i]));
    }
    assertEqualVectors(makeFlatVector<double>(expected), result);
  };

  // Repeated first argument across rows.
  check(std::vector<StrMap>(varying.size(), repeated), varying);
  // Repeated second argument across rows.
  check(varying, std::vector<StrMap>(varying.size(), repeated));
  // Repeated side changes partway but keeps its first entry.
  std::vector<StrMap> drifting = {
      repeated,
      repeated,
      repeated,
      repeatedChangedValue,
      repeatedChangedValue,
      repeatedChangedKey};
  check(drifting, varying);
  check(varying, drifting);
  // Both sides repeat.
  check(std::vector<StrMap>(4, repeated), std::vector<StrMap>(4, varying[0]));
}

TEST_F(DotProductTest, mapIntegerKeysRepeatedSide) {
  // Repeated first argument, varying second argument, including a change in
  // the repeated side partway through.
  auto map1 = makeMapVector<int32_t, double>({
      {{1, 1.0}, {2, 2.0}},
      {{1, 1.0}, {2, 2.0}},
      {{1, 1.0}, {2, 2.5}},
      {{1, 1.0}, {2, 2.5}},
  });
  auto map2 = makeMapVector<int32_t, double>({
      {{1, 3.0}, {2, 4.0}},
      {{2, 5.0}},
      {{1, 2.0}, {2, 2.0}},
      {{3, 9.0}},
  });
  auto result = evaluate("dot_product(c0, c1)", makeRowVector({map1, map2}));
  assertEqualVectors(makeFlatVector<double>({11.0, 10.0, 7.0, 0.0}), result);
}

TEST_F(DotProductTest, mapChangingContentSameShape) {
  // The first argument keeps its size and first key while its values change on
  // every row, and the second argument is smaller with a different first key
  // each row. The first argument looks repeated without ever being identical,
  // which exercises the backoff on wasted cache builds. The row count exceeds
  // the backoff cap so that the cache is re-attempted several times.
  constexpr int kRows = 1500;
  using Entries = std::vector<std::pair<int32_t, std::optional<double>>>;
  std::vector<Entries> left;
  std::vector<Entries> right;
  std::vector<double> expected;
  for (int row = 0; row < kRows; ++row) {
    Entries a;
    for (int k = 0; k < 20; ++k) {
      a.emplace_back(k, k == 0 ? 1.0 : row + k * 0.5);
    }
    Entries b = {{row % 20, 2.0}, {(row * 7 + 3) % 20, 3.0}, {100 + row, 4.0}};
    double sum = 0;
    for (const auto& [kb, vb] : b) {
      for (const auto& [ka, va] : a) {
        if (ka == kb) {
          sum += *va * *vb;
        }
      }
    }
    left.push_back(std::move(a));
    right.push_back(std::move(b));
    expected.push_back(sum);
  }
  auto result = evaluate(
      "dot_product(c0, c1)",
      makeRowVector(
          {makeMapVector<int32_t, double>(left),
           makeMapVector<int32_t, double>(right)}));
  assertEqualVectors(makeFlatVector<double>(expected), result);

  // The same input, swapped, also exercises the second argument's cache.
  auto swapped = evaluate(
      "dot_product(c0, c1)",
      makeRowVector(
          {makeMapVector<int32_t, double>(right),
           makeMapVector<int32_t, double>(left)}));
  assertEqualVectors(makeFlatVector<double>(expected), swapped);
}

TEST_F(DotProductTest, multipleRows) {
  testDotProduct<int32_t>(
      {{1, 0, 0}, {0, 1, 0}, {0, 0, 1}, {1, 1, 1}},
      {{1, 2, 3}, {1, 2, 3}, {1, 2, 3}, {1, 1, 1}},
      {1, 2, 3, 3}); // Unit vectors and all-ones
}

} // namespace
} // namespace facebook::velox::functions
