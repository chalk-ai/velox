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

#include "velox/common/caching/FileHandle.h"

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <unordered_map>

#include "velox/common/file/FileSystems.h"
#include "velox/common/file/LocalFile.h"
#include "velox/common/testutil/TempDirectoryPath.h"

namespace facebook::velox {

TEST(FileHandleTest, cacheNamespace) {
  filesystems::registerLocalFileSystem();

  const auto directory = common::testutil::TempDirectoryPath::create();
  const FileHandleKey key{directory->getPath() + "/data"};
  const FileHandleKey siblingKey{directory->getPath() + "/sibling"};
  LocalWriteFile(key.filename).append("data");
  LocalWriteFile(siblingKey.filename).append("sibling");

  const auto makeConfig = [](const std::string& cacheNamespace) {
    return std::make_shared<config::ConfigBase>(
        std::unordered_map<std::string, std::string>{
            {"file-cache-namespace", cacheNamespace}});
  };
  FileHandleGenerator primaryGenerator(makeConfig("primary"));
  FileHandleGenerator isolatedGenerator(makeConfig("isolated"));
  const auto primary = primaryGenerator(key, nullptr, nullptr);
  const auto sameNamespace =
      FileHandleGenerator(makeConfig("primary"))(key, nullptr, nullptr);
  const auto isolated = isolatedGenerator(key, nullptr, nullptr);
  const auto sibling = primaryGenerator(siblingKey, nullptr, nullptr);

  EXPECT_EQ(primary->uuid.id(), sameNamespace->uuid.id());
  EXPECT_EQ(primary->groupId.id(), sameNamespace->groupId.id());
  EXPECT_NE(primary->uuid.id(), isolated->uuid.id());
  EXPECT_NE(primary->groupId.id(), isolated->groupId.id());
  EXPECT_NE(primary->uuid.id(), sibling->uuid.id());
  EXPECT_EQ(primary->groupId.id(), sibling->groupId.id());
  EXPECT_EQ(primary->file->getName(), key.filename);
  EXPECT_EQ(isolated->file->getName(), key.filename);
  EXPECT_EQ(sibling->file->getName(), siblingKey.filename);

  const auto defaultHandle = FileHandleGenerator{}(key, nullptr, nullptr);
  const auto emptyConfig = std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{});
  const auto emptyConfigHandle =
      FileHandleGenerator(emptyConfig)(key, nullptr, nullptr);
  EXPECT_EQ(defaultHandle->uuid.id(), emptyConfigHandle->uuid.id());
  EXPECT_EQ(defaultHandle->groupId.id(), emptyConfigHandle->groupId.id());
  EXPECT_EQ(fileIds().string(defaultHandle->uuid.id()), key.filename);
  EXPECT_EQ(
      fileIds().string(defaultHandle->groupId.id()), directory->getPath());
  EXPECT_NE(defaultHandle->uuid.id(), primary->uuid.id());
  EXPECT_NE(defaultHandle->groupId.id(), primary->groupId.id());
}

} // namespace facebook::velox
