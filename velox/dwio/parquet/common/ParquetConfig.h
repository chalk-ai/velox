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

#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "velox/common/config/Config.h"
#include "velox/dwio/common/FormatConfig.h"

namespace facebook::velox::parquet {

/// Defines Parquet reader config and session properties.
class ParquetConfig {
 public:
  /// Comma-separated column dot-paths whose Parquet dictionary encoding is
  /// disabled, regardless of the global dictionary setting. Other columns
  /// retain their configured encoding. Whitespace and empty entries are
  /// ignored.
  static constexpr std::string_view kWriterSerdeDictionaryDisabledColumns =
      "parquet.writer.dictionary.disabled.columns";

  /// Comma-separated top-level columns whose dictionary vectors are
  /// flattened before Arrow export. Parquet encoding settings still apply.
  static constexpr std::string_view kWriterSerdeFlattenDictionaryColumns =
      "parquet.writer.flatten.dictionary.columns";

  VELOX_FORMAT_CONFIG(
      kBloomFilterPruningEnabledSession,
      kBloomFilterPruningEnabled,
      bloomFilterPruningEnabled,
      "bloom_filter_pruning_enabled",
      "bloom-filter-pruning-enabled",
      bool,
      false,
      "Prune row groups using parquet bloom filters for point-equality "
      "filters that statistics could not exclude. Each probe issues one "
      "extra small read per candidate (row group, column).")

  VELOX_FORMAT_CONFIG(
      kFooterSpeculativeIoSizeSession,
      kFooterSpeculativeIoSize,
      footerSpeculativeIoSize,
      "footer_speculative_io_size",
      "footer-speculative-io-size",
      uint64_t,
      256UL << 10,
      "Speculative tail-read size in bytes for Parquet files.")

  VELOX_FORMAT_CONFIG(
      kAllowInt32NarrowingSession,
      kAllowInt32Narrowing,
      allowInt32Narrowing,
      "allow_int32_narrowing",
      "allow-int32-narrowing",
      bool,
      false,
      "Allow reading INT32 Parquet columns as a narrower integer type.")

  VELOX_FORMAT_CONFIG(
      kNullStructIfAllFieldsMissingSession,
      kNullStructIfAllFieldsMissing,
      nullStructIfAllFieldsMissing,
      "null_struct_if_all_fields_missing",
      "null-struct-if-all-fields-missing",
      bool,
      false,
      "When name-based mapping is enabled and all requested struct children are missing, return NULL struct instead of a non-null struct with all-null children.")

  static constexpr uint64_t kDefaultFooterMemoryTrackingThreshold =
      std::numeric_limits<uint64_t>::max();
  VELOX_FORMAT_CONFIG(
      kFooterMemoryTrackingThresholdSession,
      kFooterMemoryTrackingThreshold,
      footerMemoryTrackingThreshold,
      "footer_memory_tracking_threshold",
      "footer-memory-tracking-threshold",
      uint64_t,
      kDefaultFooterMemoryTrackingThreshold,
      "Serialized footer size in bytes beyond which the Parquet reader "
      "estimates and reports the deserialized footer's heap footprint to "
      "the memory pool. Defaults to disabled (max uint64).")

  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterTimestampUnitSession,
      kWriterTimestampUnit,
      "writer_timestamp_unit",
      "writer.timestamp-unit",
      uint8_t,
      9,
      "Timestamp unit used by the Parquet writer. Supported values are 3 "
      "(milliseconds), 6 (microseconds), and 9 (nanoseconds).")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterEnableDictionarySession,
      kWriterEnableDictionary,
      "writer_enable_dictionary",
      "writer.enable-dictionary",
      bool,
      true,
      "Enable dictionary encoding in the Parquet writer.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterEnableStoreDecimalAsIntegerSession,
      kWriterEnableStoreDecimalAsInteger,
      "writer_enable_store_decimal_as_integer",
      "writer.enable-store-decimal-as-integer",
      bool,
      true,
      "Store short DECIMAL values as integers in the Parquet writer.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterDictionaryPageSizeLimitSession,
      kWriterDictionaryPageSizeLimit,
      "writer_dictionary_page_size_limit",
      "writer.dictionary-page-size-limit",
      std::string_view,
      "1MB",
      "Dictionary page size limit for the Parquet writer.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterDataPageVersionSession,
      kWriterDataPageVersion,
      "writer_datapage_version",
      "writer.datapage-version",
      std::string_view,
      "V1",
      "Data page version used by the Parquet writer. Supported values are V1 "
      "and V2.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterPageSizeSession,
      kWriterPageSize,
      "writer_page_size",
      "writer.page-size",
      std::string_view,
      "1MB",
      "Data page size for the Parquet writer.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterBatchSizeSession,
      kWriterBatchSize,
      "writer_batch_size",
      "writer.batch-size",
      std::string_view,
      "1024",
      "Write batch size for the Parquet writer.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterEnablePageIndexSession,
      kWriterEnablePageIndex,
      "writer_enable_page_index",
      "writer.enable-page-index",
      bool,
      false,
      "Write the Parquet page index (column index and offset index) in the "
      "Parquet writer. When enabled, per-page statistics are stored in the "
      "page index instead of the data page headers.")
  VELOX_FORMAT_CONFIG_PROPERTY(
      kWriterRowGroupSizeSession,
      kWriterRowGroupSize,
      "writer_row_group_size",
      "writer.row-group-size",
      std::string_view,
      "128MB",
      "Soft target for the serialized row group size in bytes for the Parquet "
      "writer.")
  static constexpr std::string_view kWriterCreatedBy = "writer.created-by";

  // Writer config accessors expect format-scoped configs. Connector prefixes
  // such as "hive.parquet." and "iceberg.parquet." are stripped by
  // ConfigBase::rawConfigsWithPrefix before Parquet sees these keys.
  static std::optional<uint8_t> writerTimestampUnit(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<uint8_t>(
        kWriterTimestampUnitSession, connectorConfig, kWriterTimestampUnit);
  }

  static std::optional<std::string> writerEnableDictionary(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterEnableDictionarySession,
        connectorConfig,
        kWriterEnableDictionary);
  }

  static std::optional<std::string> writerEnableStoreDecimalAsInteger(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterEnableStoreDecimalAsIntegerSession,
        connectorConfig,
        kWriterEnableStoreDecimalAsInteger);
  }

  static std::optional<std::string> writerDictionaryPageSizeLimit(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterDictionaryPageSizeLimitSession,
        connectorConfig,
        kWriterDictionaryPageSizeLimit);
  }

  static std::optional<std::string> writerDataPageVersion(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterDataPageVersionSession, connectorConfig, kWriterDataPageVersion);
  }

  static std::optional<std::string> writerPageSize(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterPageSizeSession, connectorConfig, kWriterPageSize);
  }

  static std::optional<std::string> writerBatchSize(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterBatchSizeSession, connectorConfig, kWriterBatchSize);
  }

  static std::optional<std::string> writerEnablePageIndex(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterEnablePageIndexSession, connectorConfig, kWriterEnablePageIndex);
  }

  static std::optional<std::string> writerRowGroupSize(
      const config::ConfigBase& connectorConfig,
      const config::ConfigBase& session) {
    return session.getLegacyWithFallback<std::string>(
        kWriterRowGroupSizeSession, connectorConfig, kWriterRowGroupSize);
  }

  static std::optional<std::string> writerCreatedBy(
      const config::ConfigBase& connectorConfig) {
    return connectorConfig.get<std::string>(std::string(kWriterCreatedBy));
  }

  /// Serde parameter key for overriding the Parquet writer timestamp unit.
  /// Accepts numeric values 3 (milliseconds), 6 (microseconds), and 9
  /// (nanoseconds).
  static constexpr std::string_view kWriterSerdeTimestampUnit =
      "parquet.writer.timestamp.unit";

  /// Serde parameter key for overriding the Parquet writer timestamp timezone.
  /// Empty string disables timezone conversion.
  static constexpr std::string_view kWriterSerdeTimestampTimezone =
      "parquet.writer.timestamp.timezone";

  /// Serde parameter key holding a comma-separated list of column dot-paths
  /// to write parquet bloom filters for.
  static constexpr std::string_view kWriterSerdeBloomFilterColumns =
      "parquet.writer.bloom.filter.columns";

  /// Serde parameter key for the bloom filter false positive probability,
  /// in (0, 1). Applies to every column listed in
  /// kWriterSerdeBloomFilterColumns.
  static constexpr std::string_view kWriterSerdeBloomFilterFpp =
      "parquet.writer.bloom.filter.fpp";

  /// Serde parameter key for the bloom filter expected number of distinct
  /// values. Applies to every column listed in
  /// kWriterSerdeBloomFilterColumns.
  static constexpr std::string_view kWriterSerdeBloomFilterNdv =
      "parquet.writer.bloom.filter.ndv";

  /// Registers Parquet session properties with a config provider.
  static void registerProperties(
      std::vector<config::ConfigProperty>& properties,
      std::string_view sessionPrefix) {
    dwio::common::registerFormatConfigProperty<
        kBloomFilterPruningEnabledSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kFooterSpeculativeIoSizeSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kAllowInt32NarrowingSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kFooterMemoryTrackingThresholdSessionProperty>(
        properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterTimestampUnitSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterEnableDictionarySessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterEnableStoreDecimalAsIntegerSessionProperty>(
        properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterDictionaryPageSizeLimitSessionProperty>(
        properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterDataPageVersionSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<kWriterPageSizeSessionProperty>(
        properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<kWriterBatchSizeSessionProperty>(
        properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterEnablePageIndexSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kWriterRowGroupSizeSessionProperty>(properties, sessionPrefix);
    dwio::common::registerFormatConfigProperty<
        kNullStructIfAllFieldsMissingSessionProperty>(
        properties, sessionPrefix);
  }
};

} // namespace facebook::velox::parquet
