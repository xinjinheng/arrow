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

#include "arrow/array/versioned_data.h"

#include <gtest/gtest.h>

#include "arrow/array/array_nested.h"
#include "arrow/buffer.h"
#include "arrow/type.h"
#include "arrow/util/macros.h"

namespace arrow {

class TestVersionedArrayData : public ::testing::Test {
protected:
  void SetUp() override {
    // Create a simple struct array for testing
    auto field1 = field("id", int64());
    auto field2 = field("value", int64());
    auto struct_type = struct_({field1, field2});
    
    // Create data for id field
    auto id_data = ArrayData::Make(int64(), 3, {nullptr, ArrayData::MakeBuffer({1, 2, 3})});
    auto id_array = std::make_shared<Int64Array>(id_data);
    
    // Create data for value field
    auto value_data = ArrayData::Make(int64(), 3, {nullptr, ArrayData::MakeBuffer({10, 20, 30})});
    auto value_array = std::make_shared<Int64Array>(value_data);
    
    // Create struct array
    auto struct_data = ArrayData::Make(struct_type, 3, {nullptr}, {id_data, value_data});
    struct_array_ = std::make_shared<StructArray>(struct_data);
    
    // Create a simple list array for testing
    auto list_type = list(int64());
    auto list_values_data = ArrayData::Make(int64(), 6, {nullptr, ArrayData::MakeBuffer({1, 2, 3, 4, 5, 6})});
    auto list_offsets_data = ArrayData::MakeBuffer({0, 2, 5, 6});
    auto list_data = ArrayData::Make(list_type, 3, {nullptr, list_offsets_data}, {list_values_data});
    list_array_ = std::make_shared<ListArray>(list_data);
    
    // Create a simple fixed size list array for testing
    auto fs_list_type = fixed_size_list(int64(), 2);
    auto fs_list_values_data = ArrayData::Make(int64(), 6, {nullptr, ArrayData::MakeBuffer({1, 2, 3, 4, 5, 6})});
    auto fs_list_data = ArrayData::Make(fs_list_type, 3, {nullptr}, {fs_list_values_data});
    fs_list_array_ = std::make_shared<FixedSizeListArray>(fs_list_data);
  }
  
  std::shared_ptr<StructArray> struct_array_;
  std::shared_ptr<ListArray> list_array_;
  std::shared_ptr<FixedSizeListArray> fs_list_array_;
};

TEST_F(TestVersionedArrayData, StructFieldUpdate) {
  // Create versioned array data
  auto versioned_data = std::make_shared<VersionedArrayData>(struct_array_->data());
  
  // Create new value for update
  auto new_value_data = ArrayData::Make(int64(), 1, {nullptr, ArrayData::MakeBuffer({99})});
  
  // Apply update to the second field of the first struct element
  UpdateOperation update(UpdateType::MODIFY, 0, 1, new_value_data);
  ASSERT_OK(versioned_data->ApplyUpdates({update}));
  
  // Get the updated data
  auto updated_data = versioned_data->GetCurrentData();
  auto updated_struct = std::make_shared<StructArray>(updated_data);
  
  // Verify the update
  auto value_field = std::static_pointer_cast<Int64Array>(updated_struct->field(1));
  EXPECT_EQ(value_field->Value(0), 99);
  EXPECT_EQ(value_field->Value(1), 20);
  EXPECT_EQ(value_field->Value(2), 30);
  
  // Commit the update
  ASSERT_OK(versioned_data->Commit());
  EXPECT_EQ(versioned_data->version(), 2);
  
  // Rollback should have no effect since we committed
  ASSERT_OK(versioned_data->Rollback());
  updated_data = versioned_data->GetCurrentData();
  updated_struct = std::make_shared<StructArray>(updated_data);
  value_field = std::static_pointer_cast<Int64Array>(updated_struct->field(1));
  EXPECT_EQ(value_field->Value(0), 99);
}

TEST_F(TestVersionedArrayData, ListElementUpdate) {
  // Create versioned array data
  auto versioned_data = std::make_shared<VersionedArrayData>(list_array_->data());
  
  // Create new value for update
  auto new_value_data = ArrayData::Make(int64(), 1, {nullptr, ArrayData::MakeBuffer({99})});
  
  // Apply update to the first element of the first list
  UpdateOperation update(UpdateType::MODIFY, 0, 0, new_value_data);
  ASSERT_OK(versioned_data->ApplyUpdates({update}));
  
  // Get the updated data
  auto updated_data = versioned_data->GetCurrentData();
  auto updated_list = std::make_shared<ListArray>(updated_data);
  
  // Verify the update
  auto values = std::static_pointer_cast<Int64Array>(updated_list->values());
  EXPECT_EQ(values->Value(0), 99);  // Updated element
  EXPECT_EQ(values->Value(1), 2);    // Unchanged
  EXPECT_EQ(values->Value(2), 3);    // Unchanged
  
  // Rollback the update
  ASSERT_OK(versioned_data->Rollback());
  
  // Verify rollback
  auto rolled_back_data = versioned_data->GetCurrentData();
  auto rolled_back_list = std::make_shared<ListArray>(rolled_back_data);
  values = std::static_pointer_cast<Int64Array>(rolled_back_list->values());
  EXPECT_EQ(values->Value(0), 1);  // Original value
}

TEST_F(TestVersionedArrayData, FixedSizeListElementUpdate) {
  // Create versioned array data
  auto versioned_data = std::make_shared<VersionedArrayData>(fs_list_array_->data());
  
  // Create new value for update
  auto new_value_data = ArrayData::Make(int64(), 1, {nullptr, ArrayData::MakeBuffer({99})});
  
  // Apply update to the second element of the second fixed size list
  UpdateOperation update(UpdateType::MODIFY, 1, 1, new_value_data);
  ASSERT_OK(versioned_data->ApplyUpdates({update}));
  
  // Get the updated data
  auto updated_data = versioned_data->GetCurrentData();
  auto updated_fs_list = std::make_shared<FixedSizeListArray>(updated_data);
  
  // Verify the update
  auto values = std::static_pointer_cast<Int64Array>(updated_fs_list->values());
  EXPECT_EQ(values->Value(3), 99);  // Updated element (second element of second list)
  EXPECT_EQ(values->Value(2), 3);    // Unchanged (first element of second list)
  EXPECT_EQ(values->Value(4), 5);    // Unchanged (first element of third list)
  
  // Commit the update
  ASSERT_OK(versioned_data->Commit());
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}

}  // namespace arrow
