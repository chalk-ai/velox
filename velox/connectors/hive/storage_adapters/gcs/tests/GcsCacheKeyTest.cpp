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

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

#include "velox/common/config/Config.h"
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/hive/HiveConfig.h"
#include "velox/connectors/hive/storage_adapters/gcs/RegisterGcsFileSystem.h"

namespace facebook::velox::filesystems {
namespace {

TEST(GcsCacheKeyTest, customCacheKey) {
  constexpr auto kConfigKey = "test.cache-key";
  constexpr std::string_view kPath = "gs://test-bucket/test-object";
  const auto makeConfig = [=](const std::string& key) {
    return std::make_shared<const config::ConfigBase>(
        std::unordered_map<std::string, std::string>{
            {connector::hive::HiveConfig::kGcsEndpoint, "http://localhost:1"},
            {kConfigKey, key}});
  };

  registerGcsFileSystem(
      [=](std::shared_ptr<const config::ConfigBase> properties,
          std::string_view path) {
        EXPECT_EQ(path, kPath);
        const auto credential = properties
            ? properties->get<std::string>(kConfigKey, "")
            : std::string("first");
        return fmt::format("test-bucket-{}", credential);
      });
  // Repeat registration before the cache has any entries.
  registerGcsFileSystem();

  const auto first = getFileSystem(kPath, makeConfig("first"));
  ASSERT_NE(first, nullptr);
  const auto second = getFileSystem(kPath, makeConfig("second"));
  EXPECT_NE(second, nullptr);
  EXPECT_NE(first, second);
  EXPECT_EQ(first, getFileSystem(kPath, makeConfig("first")));
  EXPECT_EQ(first, getFileSystem(kPath, nullptr));
}

} // namespace
} // namespace facebook::velox::filesystems
