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

/// Maps a connector config and a gs:// path to the key of the cached
/// filesystem that serves it. Each cached filesystem is bound to one bucket and
/// one set of credentials, so the key must include the path's bucket.
using CacheKeyFn = std::function<
    std::string(std::shared_ptr<const config::ConfigBase>, std::string_view)>;

/// Registers the GCS filesystem. Pass `cacheKeyFunc` to give connectors with
/// different credentials separate filesystems for the same bucket; without it
/// the key is the endpoint plus the bucket. Only the first call registers, so
/// later calls, with or without a function, have no effect. Thread-safe.
void registerGcsFileSystem(CacheKeyFn cacheKeyFunc = nullptr);

using GcsOAuthCredentialsProviderFactory =
    std::function<std::shared_ptr<GcsOAuthCredentialsProvider>(
        const std::shared_ptr<connector::hive::HiveConfig>& hiveConfig)>;

void registerGcsOAuthCredentialsProvider(
    const std::string& providerName,
    const GcsOAuthCredentialsProviderFactory& factory);

} // namespace facebook::velox::filesystems
