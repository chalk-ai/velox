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

#include "velox/connectors/hive/HiveSplitReader.h"

#include "velox/connectors/hive/FileConfig.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/HiveConnectorUtil.h"
#include "velox/core/Expressions.h"
#include "velox/dwio/common/Options.h"
#include "velox/expression/Expr.h"

#include <folly/String.h>

namespace facebook::velox::connector::hive {

HiveSplitReader::HiveSplitReader(
    const std::shared_ptr<const HiveConnectorSplit>& hiveSplit,
    const FileTableHandlePtr& tableHandle,
    const std::unordered_map<std::string, FileColumnHandlePtr>* partitionKeys,
    const ConnectorQueryCtx* connectorQueryCtx,
    const std::shared_ptr<const FileConfig>& fileConfig,
    const RowTypePtr& readerOutputType,
    const std::shared_ptr<io::IoStatistics>& dataIoStats,
    const std::shared_ptr<io::IoStatistics>& metadataIoStats,
    const std::shared_ptr<IoStats>& ioStats,
    FileHandleFactory* fileHandleFactory,
    folly::Executor* ioExecutor,
    const std::shared_ptr<common::ScanSpec>& scanSpec,
    const std::unordered_map<std::string, FileColumnHandlePtr>* infoColumns,
    std::vector<column_index_t> bucketChannels,
    const common::SubfieldFilters* subfieldFiltersForValidation)
    : FileSplitReader(
          hiveSplit,
          tableHandle,
          partitionKeys,
          connectorQueryCtx,
          fileConfig,
          readerOutputType,
          dataIoStats,
          metadataIoStats,
          ioStats,
          fileHandleFactory,
          ioExecutor,
          scanSpec,
          subfieldFiltersForValidation),
      hiveSplit_(hiveSplit),
      infoColumns_(infoColumns) {
  if (!bucketChannels.empty()) {
    bucketChannels_ = {bucketChannels.begin(), bucketChannels.end()};
    partitionFunction_ = std::make_unique<HivePartitionFunction>(
        hiveSplit_->bucketConversion->tableBucketCount,
        std::move(bucketChannels));
  }
}

void HiveSplitReader::prepareSplit(
    std::shared_ptr<common::MetadataFilter> metadataFilter,
    dwio::common::RuntimeStats& runtimeStats,
    const folly::F14FastMap<std::string, std::string>& fileReadOps) {
  validateSynthesizedColumnFilters();
  FileSplitReader::prepareSplit(
      std::move(metadataFilter), runtimeStats, fileReadOps);
}

void HiveSplitReader::validateSynthesizedColumnFilters() const {
  if (!subfieldFiltersForValidation_ || !infoColumns_) {
    return;
  }
  const auto& splitInfoColumns = hiveSplit_->infoColumns;
  for (const auto& [subfield, filter] : *subfieldFiltersForValidation_) {
    const auto& fieldName = subfield.toString();
    auto infoColIter = splitInfoColumns.find(fieldName);
    if (infoColIter == splitInfoColumns.end()) {
      continue;
    }
    bool passed = false;
    const auto& value = infoColIter->second;
    auto handleIter = infoColumns_->find(fieldName);
    VELOX_CHECK(
        handleIter != infoColumns_->end(),
        "Column handle for synthesized column '{}' not found in infoColumns",
        fieldName);
    TypeKind typeKind = handleIter->second->dataType()->kind();
    switch (typeKind) {
      case TypeKind::BIGINT:
      case TypeKind::INTEGER:
        passed = common::applyFilter(*filter, folly::to<int64_t>(value));
        break;
      case TypeKind::VARCHAR:
        passed = common::applyFilter(*filter, value);
        break;
      default:
        VELOX_FAIL("Unexpected type for synthesized column '{}'.", fieldName);
    }
    VELOX_CHECK(
        passed,
        "Synthesized column '{}' failed filter validation. "
        "Filter: {}, Value: '{}'. Split: {}",
        fieldName,
        filter->toString(),
        value,
        fileSplit_->toString());
  }
}

namespace {
bool isTableParameterSet(
    const std::unordered_map<std::string, std::string>& tableParameters,
    const char* name) {
  const auto it = tableParameters.find(name);
  return it != tableParameters.end() && it->second == "true";
}

// Whether the table asks a split to fail, rather than read nulls, when its
// file lacks a requested column.
bool failOnMissingColumns(
    const std::unordered_map<std::string, std::string>& tableParameters) {
  return isTableParameterSet(
      tableParameters, dwio::common::TableParameter::kFailOnMissingColumns);
}

// Whether the table asks a split to cast a column its file stores as a type
// other than the requested one.
bool castMismatchedColumns(
    const std::unordered_map<std::string, std::string>& tableParameters) {
  return isTableParameterSet(
      tableParameters, dwio::common::TableParameter::kCastMismatchedColumns);
}
} // namespace

HiveSplitReader::~HiveSplitReader() = default;

std::vector<TypePtr> HiveSplitReader::adaptColumns(
    const RowTypePtr& fileType,
    const RowTypePtr& tableSchema) const {
  std::vector<TypePtr> columnTypes = fileType->children();

  auto& childrenSpecs = scanSpec_->children();
  for (size_t i = 0; i < childrenSpecs.size(); ++i) {
    auto* childSpec = childrenSpecs[i].get();
    const std::string& fieldName = childSpec->fieldName();

    auto partitionIt = fileSplit_->partitionKeys.find(fieldName);
    if (partitionIt != fileSplit_->partitionKeys.end()) {
      setPartitionValue(childSpec, fieldName, partitionIt->second);
    } else if (
        hiveSplit_->infoColumns.find(fieldName) !=
        hiveSplit_->infoColumns.end()) {
      auto iter = hiveSplit_->infoColumns.find(fieldName);
      auto infoColumnType =
          readerOutputType_->childAt(readerOutputType_->getChildIdx(fieldName));
      auto constant = newConstantFromString(
          infoColumnType,
          iter->second,
          connectorQueryCtx_->memoryPool(),
          fileConfig_->readTimestampPartitionValueAsLocalTime(
              connectorQueryCtx_->sessionProperties()),
          false);
      childSpec->setConstantValue(constant);
    } else if (
        childSpec->columnType() == common::ScanSpec::ColumnType::kRegular) {
      auto fileTypeIdx = fileType->getChildIdxIfExists(fieldName);
      if (!fileTypeIdx.has_value()) {
        VELOX_USER_CHECK(
            !failOnMissingColumns(tableHandle_->tableParameters()),
            "Column '{}' is missing from file {}, which has columns [{}]",
            fieldName,
            fileSplit_->filePath,
            folly::join(", ", fileType->names()));
        auto outputTypeIdx = readerOutputType_->getChildIdxIfExists(fieldName);
        TypePtr fieldType;
        if (outputTypeIdx.has_value()) {
          // Field name exists in the user-specified output type.
          fieldType = readerOutputType_->childAt(outputTypeIdx.value());
        } else {
          VELOX_CHECK_NOT_NULL(
              tableSchema,
              "Unable to resolve column '{}': table schema is null.",
              fieldName);
          auto fieldTypeIdx = tableSchema->getChildIdxIfExists(fieldName);
          VELOX_CHECK(
              fieldTypeIdx.has_value(),
              "Unable to resolve column '{}': column not found in table schema.",
              fieldName);
          fieldType = tableSchema->childAt(fieldTypeIdx.value());
        }
        childSpec->setConstantValue(
            BaseVector::createNullConstant(
                fieldType, 1, connectorQueryCtx_->memoryPool()));
      } else {
        childSpec->setConstantValue(nullptr);
        auto outputTypeIdx = readerOutputType_->getChildIdxIfExists(fieldName);
        const bool castMismatched =
            castMismatchedColumns(tableHandle_->tableParameters());
        if (outputTypeIdx.has_value()) {
          auto& outputType = readerOutputType_->childAt(*outputTypeIdx);
          auto& columnType = columnTypes[*fileTypeIdx];
          if (childSpec->isFlatMapAsStruct()) {
            VELOX_CHECK(outputType->isRow() && columnType->isMap());
          } else if (castMismatched && !columnType->equivalent(*outputType)) {
            // The row reader reads the file's type and next() casts it. A
            // pushed-down filter would compare the file's values against
            // bounds of the requested type.
            VELOX_USER_CHECK(
                !childSpec->hasFilter(),
                "Column '{}' is {} in file {} and cannot be cast to {} under a pushed-down filter",
                fieldName,
                columnType->toString(),
                fileSplit_->filePath,
                outputType->toString());
          } else {
            columnType = outputType;
          }
        } else if (castMismatched && tableSchema) {
          // A column read only for its filter is not cast.
          const auto tableTypeIdx = tableSchema->getChildIdxIfExists(fieldName);
          VELOX_USER_CHECK(
              !tableTypeIdx.has_value() ||
                  columnTypes[*fileTypeIdx]->equivalent(
                      *tableSchema->childAt(*tableTypeIdx)),
              "Column '{}' is {} in file {} and cannot be cast to {} under a pushed-down filter",
              fieldName,
              columnTypes[*fileTypeIdx]->toString(),
              fileSplit_->filePath,
              tableSchema->childAt(*tableTypeIdx)->toString());
        }
      }
    }
  }

  scanSpec_->resetCachedValues(false);

  return columnTypes;
}

void HiveSplitReader::configureBaseReaderOptions() {
  hive::configureReaderOptions(
      fileConfig_,
      connectorQueryCtx_,
      tableHandle_,
      fileSplit_,
      hiveSplit_->serdeParameters,
      baseReaderOpts_);
  baseReaderOpts_.setAllowRequestedTypeMismatch(
      castMismatchedColumns(tableHandle_->tableParameters()));
}

void HiveSplitReader::prepareCastColumns(const RowTypePtr& adaptedFileType) {
  castColumns_.clear();
  castReadType_.reset();
  if (!castMismatchedColumns(tableHandle_->tableParameters())) {
    return;
  }
  auto readTypes = readerOutputType_->children();
  for (const auto& childSpec : scanSpec_->children()) {
    if (childSpec->columnType() != common::ScanSpec::ColumnType::kRegular ||
        childSpec->isConstant() || !childSpec->keepValues()) {
      continue;
    }
    const auto& name = childSpec->fieldName();
    const auto fileTypeIdx = adaptedFileType->getChildIdxIfExists(name);
    const auto channel = childSpec->channel();
    if (!fileTypeIdx.has_value() || channel >= readTypes.size()) {
      continue;
    }
    const auto& fileType = adaptedFileType->childAt(*fileTypeIdx);
    const auto& outputType = readerOutputType_->childAt(channel);
    if (fileType->equivalent(*outputType)) {
      continue;
    }
    readTypes[channel] = fileType;
    auto cast = std::make_shared<core::CastTypedExpr>(
        outputType,
        std::make_shared<core::FieldAccessTypedExpr>(fileType, name),
        /*isTryCast=*/false);
    castColumns_.push_back(
        {channel,
         name,
         connectorQueryCtx_->expressionEvaluator()->compile(cast)});
  }
  if (!castColumns_.empty()) {
    castReadType_ = ROW(readerOutputType_->names(), std::move(readTypes));
  }
}

VectorPtr HiveSplitReader::castColumns(const RowVector& read) {
  auto children = read.children();
  const SelectivityVector rows(read.size());
  for (const auto& column : castColumns_) {
    VELOX_USER_CHECK(
        !scanSpec_->childByName(column.name)->hasFilter(),
        "Column '{}' is {} in file {} and cannot be cast to {} under a pushed-down filter",
        column.name,
        castReadType_->childAt(column.channel)->toString(),
        fileSplit_->filePath,
        readerOutputType_->childAt(column.channel)->toString());
    auto input = std::make_shared<RowVector>(
        read.pool(),
        ROW({column.name}, {castReadType_->childAt(column.channel)}),
        nullptr,
        read.size(),
        std::vector<VectorPtr>{
            BaseVector::loadedVectorShared(children[column.channel])});
    VectorPtr result;
    connectorQueryCtx_->expressionEvaluator()->evaluate(
        column.cast.get(), rows, *input, result);
    children[column.channel] = std::move(result);
  }
  return std::make_shared<RowVector>(
      read.pool(),
      readerOutputType_,
      nullptr,
      read.size(),
      std::move(children));
}

void HiveSplitReader::configureBaseRowReaderOptions(
    std::shared_ptr<common::MetadataFilter> metadataFilter,
    RowTypePtr rowType) {
  prepareCastColumns(rowType);
  if (!castColumns_.empty()) {
    // The metadata filter compares file statistics against bounds of the
    // requested types.
    metadataFilter.reset();
  }
  hive::configureRowReaderOptions(
      tableHandle_->tableParameters(),
      scanSpec_,
      std::move(metadataFilter),
      rowType,
      fileSplit_,
      hiveSplit_->serdeParameters,
      fileConfig_,
      connectorQueryCtx_->sessionProperties(),
      ioExecutor_,
      baseRowReaderOpts_);
}

std::vector<BaseVector::CopyRange> HiveSplitReader::bucketConversionRows(
    const RowVector& vector) {
  partitions_.clear();
  partitionFunction_->partition(vector, partitions_);
  const auto bucketToKeep = *hiveSplit_->tableBucketNumber;
  const auto partitionBucketCount =
      hiveSplit_->bucketConversion->partitionBucketCount;
  std::vector<BaseVector::CopyRange> ranges;
  for (vector_size_t i = 0; i < vector.size(); ++i) {
    VELOX_CHECK_EQ((partitions_[i] - bucketToKeep) % partitionBucketCount, 0);
    if (partitions_[i] == bucketToKeep) {
      auto& r = ranges.emplace_back();
      r.sourceIndex = i;
      r.targetIndex = ranges.size() - 1;
      r.count = 1;
    }
  }
  return ranges;
}

void HiveSplitReader::applyBucketConversion(
    VectorPtr& output,
    const std::vector<BaseVector::CopyRange>& ranges) {
  auto filtered =
      BaseVector::create(output->type(), ranges.size(), output->pool());
  filtered->copyRanges(output.get(), ranges);
  output = std::move(filtered);
}

uint64_t HiveSplitReader::next(uint64_t size, VectorPtr& output) {
  uint64_t numScanned;
  if (castColumns_.empty()) {
    numScanned = FileSplitReader::next(size, output);
  } else {
    // A fresh vector per batch: 'output' shares the columns that need no cast.
    VectorPtr read =
        BaseVector::create(castReadType_, 0, connectorQueryCtx_->memoryPool());
    numScanned = FileSplitReader::next(size, read);
    output = castColumns(*read->asChecked<RowVector>());
  }
  if (numScanned > 0 && output->size() > 0 && partitionFunction_) {
    applyBucketConversion(
        output, bucketConversionRows(*output->asChecked<RowVector>()));
  }
  return numScanned;
}

} // namespace facebook::velox::connector::hive
