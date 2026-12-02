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

#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace facebook::velox::config {
class ConfigBase;
}

namespace facebook::velox::connector::hive {
class HiveConfig;
}

namespace facebook::velox::filesystems {
class GcsOAuthCredentialsProvider;

using CacheKeyFn = std::function<
    std::string(std::shared_ptr<const config::ConfigBase>, std::string_view)>;

// Pass a cache key function on the first registration to give connectors with
// different credentials separate filesystem instances for the same bucket.
void registerGcsFileSystem(CacheKeyFn cacheKeyFunc = nullptr);

using GcsOAuthCredentialsProviderFactory =
    std::function<std::shared_ptr<GcsOAuthCredentialsProvider>(
        const std::shared_ptr<connector::hive::HiveConfig>& hiveConfig)>;

void registerGcsOAuthCredentialsProvider(
    const std::string& providerName,
    const GcsOAuthCredentialsProviderFactory& factory);

} // namespace facebook::velox::filesystems
