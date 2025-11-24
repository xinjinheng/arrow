// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "arrow/array/data.h"
#include "arrow/result.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "arrow/util/macros.h"
#include "arrow/util/visibility.h"

namespace arrow {

/// rief An enum representing the type of update operation
enum class UpdateType {
  MODIFY,    ///< Modify an existing element
  INSERT,    ///< Insert a new element
  DELETE     ///< Delete an existing element
};

/// rief A struct representing a single update operation
struct ARROW_EXPORT UpdateOperation {
  UpdateType type;
  int64_t position;  ///< Position in the array (for MODIFY and DELETE)
  int64_t index;     ///< Index in the child array (for nested structures)
  std::shared_ptr<ArrayData> new_data;  ///< New data for MODIFY and INSERT
  
  UpdateOperation(UpdateType t, int64_t pos, int64_t idx, std::shared_ptr<ArrayData> data)
      : type(t), position(pos), index(idx), new_data(std::move(data)) {}
};

/// rief A versioned array data structure that supports incremental updates
class ARROW_EXPORT VersionedArrayData {
public:
  VersionedArrayData(std::shared_ptr<ArrayData> base_data);
  
  /// rief Apply a list of updates atomically
  Status ApplyUpdates(const std::vector<UpdateOperation>& updates);
  
  /// rief Commit the current updates, creating a new version
  Status Commit();
  
  /// rief Rollback the current updates, reverting to the last committed version
  Status Rollback();
  
  /// rief Get the current version of the array data
  std::shared_ptr<ArrayData> GetCurrentData() const;
  
  /// rief Get the base (last committed) version of the array data
  std::shared_ptr<ArrayData> GetBaseData() const;
  
  /// rief Get the version number
  int64_t version() const { return version_; }
  
private:
  std::shared_ptr<ArrayData> base_data_;  ///< Last committed version
  std::shared_ptr<ArrayData> current_data_;  ///< Current version with pending updates
  std::vector<UpdateOperation> pending_updates_;  ///< Pending updates
  int64_t version_;  ///< Version number
};

/// rief A helper class for performing updates on nested arrays
class ARROW_EXPORT ArrayUpdater {
public:
  static Result<std::shared_ptr<ArrayData>> UpdateStructField(
      const std::shared_ptr<ArrayData>& struct_data, int64_t position, int field_idx,
      const std::shared_ptr<ArrayData>& new_value_data);
  
  static Result<std::shared_ptr<ArrayData>> UpdateListElement(
      const std::shared_ptr<ArrayData>& list_data, int64_t position, int element_idx,
      const std::shared_ptr<ArrayData>& new_value_data);
  
  static Result<std::shared_ptr<ArrayData>> UpdateFixedSizeListElement(
      const std::shared_ptr<ArrayData>& fs_list_data, int64_t position, int element_idx,
      const std::shared_ptr<ArrayData>& new_value_data);
  
  static Result<std::shared_ptr<ArrayData>> UpdateUnionElement(
      const std::shared_ptr<ArrayData>& union_data, int64_t position,
      const std::shared_ptr<ArrayData>& new_value_data);
};

}  // namespace arrow
