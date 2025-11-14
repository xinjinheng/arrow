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

#include "arrow/compute/kernels/scalar_masking.h"
#include "arrow/compute/kernels/test_util.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"

namespace arrow {
namespace compute {\n
namespace {

testing::RandomArrayGenerator rand_gen;

class TestScalarMasking : public ::testing::Test {
 protected:
  void SetUp() override {
    // 创建测试用的字符串数组
    std::vector<std::string> str_values = {"13812345678", "110101199001011234", "test@example.com", "password123"};
    std::vector<std::string> large_str_values = {"abcdefghijklmnopqrstuvwxyz", "0123456789abcdefghijklmnopqrstuvwxyz"};
    
    str_array_ = ArrayFromVector<std::string>(str_values);
    large_str_array_ = ArrayFromVector<std::string>(large_str_values);
  }
  
  std::shared_ptr<Array> str_array_;
  std::shared_ptr<Array> large_str_array_;
};

// 测试默认参数的部分掩码
test::FunctionContext MakeFunctionContext() {
  return test::FunctionContext();
}

TEST_F(TestScalarMasking, TestPartialMaskDefault) {
  FunctionContext ctx = MakeFunctionContext();
  
  // 默认参数：前缀3，后缀4，掩码'*'
  Datum result = *ComputeFunction("partial_mask", {Datum(str_array_)}, &ctx);
  
  // 验证结果
  std::shared_ptr<Array> result_array = result.make_array();
  
  // 13812345678 -> 138********78
  // 110101199001011234 -> 110**********1234
  // test@example.com -> tes**********m
  // password123 -> pas********d
  std::vector<std::string> expected_values = {"138********78", "110**********1234", "tes**********m", "pas********d"};
  std::shared_ptr<Array> expected_array = ArrayFromVector<std::string>(expected_values);
  
  AssertArrayEquals(*expected_array, *result_array);
}

// 测试自定义参数的部分掩码
TEST_F(TestScalarMasking, TestPartialMaskCustom) {
  FunctionContext ctx = MakeFunctionContext();
  
  // 自定义参数：前缀2，后缀2，掩码'x'
  PartialMaskOptions options;
  options.prefix_length = 2;
  options.suffix_length = 2;
  options.mask_char = 'x';
  
  Datum result = *ComputeFunction("partial_mask", {Datum(str_array_)}, &ctx, &options);
  
  // 验证结果
  std::shared_ptr<Array> result_array = result.make_array();
  
  // 13812345678 -> 13xxxxxxxx78
  // 110101199001011234 -> 11xxxxxxxxxxxx1234
  // test@example.com -> texxxxxxxxxxxxxxxxm
  // password123 -> paxxxxxxxxd
  std::vector<std::string> expected_values = {"13xxxxxxxx78", "11xxxxxxxxxxxx1234", "texxxxxxxxxxxxxxxxm", "paxxxxxxxxd"};
  std::shared_ptr<Array> expected_array = ArrayFromVector<std::string>(expected_values);
  
  AssertArrayEquals(*expected_array, *result_array);
}

// 测试默认参数的替换掩码
TEST_F(TestScalarMasking, TestReplaceMaskDefault) {
  FunctionContext ctx = MakeFunctionContext();
  
  // 默认参数：替换为"***"
  Datum result = *ComputeFunction("replace_mask", {Datum(str_array_)}, &ctx);
  
  // 验证结果
  std::shared_ptr<Array> result_array = result.make_array();
  
  // 所有值都应该被替换为"***"
  std::vector<std::string> expected_values = {"***", "***", "***", "***"};
  std::shared_ptr<Array> expected_array = ArrayFromVector<std::string>(expected_values);
  
  AssertArrayEquals(*expected_array, *result_array);
}

// 测试自定义参数的替换掩码
TEST_F(TestScalarMasking, TestReplaceMaskCustom) {
  FunctionContext ctx = MakeFunctionContext();
  
  // 自定义参数：替换为"[REDACTED]"
  ReplaceMaskOptions options;
  options.replacement = "[REDACTED]";
  
  Datum result = *ComputeFunction("replace_mask", {Datum(str_array_)}, &ctx, &options);
  
  // 验证结果
  std::shared_ptr<Array> result_array = result.make_array();
  
  // 所有值都应该被替换为"[REDACTED]"
  std::vector<std::string> expected_values = {"[REDACTED]", "[REDACTED]", "[REDACTED]", "[REDACTED]"};
  std::shared_ptr<Array> expected_array = ArrayFromVector<std::string>(expected_values);
  
  AssertArrayEquals(*expected_array, *result_array);
}

// 测试 LargeString 类型的部分掩码
TEST_F(TestScalarMasking, TestPartialMaskLargeString) {
  FunctionContext ctx = MakeFunctionContext();
  
  // 自定义参数：前缀5，后缀5，掩码'#'
  PartialMaskOptions options;
  options.prefix_length = 5;
  options.suffix_length = 5;
  options.mask_char = '#';
  
  Datum result = *ComputeFunction("partial_mask", {Datum(large_str_array_)}, &ctx, &options);
  
  // 验证结果
  std::shared_ptr<Array> result_array = result.make_array();
  
  // abcdefghijklmnopqrstuvwxyz -> abcde###########vwxyz
  // 0123456789abcdefghijklmnopqrstuvwxyz -> 01234######################vwxyz
  std::vector<std::string> expected_values = {"abcde###########vwxyz", "01234######################vwxyz"};
  std::shared_ptr<Array> expected_array = ArrayFromVector<std::string>(expected_values);
  
  AssertArrayEquals(*expected_array, *result_array);
}

// 测试哈希掩码
TEST_F(TestScalarMasking, TestHashMask) {
  FunctionContext ctx = MakeFunctionContext();
  
  Datum result = *ComputeFunction("hash_mask", {Datum(str_array_)}, &ctx);
  
  // 验证结果类型
  std::shared_ptr<Array> result_array = result.make_array();
  ASSERT_EQ(result_array->type()->id(), Type::STRING);
  
  // 哈希结果不固定，只要长度合理即可
  for (int64_t i = 0; i < result_array->length(); ++i) {
    if (!result_array->IsNull(i)) {
      int64_t result_length = static_cast<const StringArray*>(result_array.get())->value_length(i);
      // 哈希结果应该是固定长度的（基于哈希算法）
      ASSERT_EQ(result_length, 64); // SHA-256 哈希值长度为 64 个字符
    }
  }
}

} // namespace

} // namespace compute
} // namespace arrow

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}