#include <gtest/gtest.h>

#include "arrow/array.h"
#include "arrow/array/array_string.h"
#include "arrow/compute/kernels/scalar_masking_test.h"
#include "arrow/io/memory.h"
#include "arrow/ipc/array.h"
#include "arrow/ipc/json.h"
#include "arrow/util/compression.h"
#include "arrow/util/incremental_compression.h"

using namespace arrow;
using namespace arrow::util;
using namespace arrow::compute;

// 测试状态序列化和反序列化
TEST(TestIncrementalCompressionStateSerializer, SerializeDeserialize) {
  // 创建一个测试状态
  IncrementalCompressionState state;
  
  // 创建一个字典
  auto dictionary = std::make_shared<StringArray>(5, 
    std::vector<std::string>{"apple", "banana", "cherry", "date", "elderberry"},
    nullptr);
  state.dictionary = dictionary;
  
  // 创建频率统计
  state.frequency_map["apple"] = 10;
  state.frequency_map["banana"] = 20;
  state.frequency_map["cherry"] = 30;
  
  // 设置版本号
  state.version = 1;
  
  // 序列化状态
  auto serialize_result = IncrementalCompressionStateSerializer::Serialize(state);
  ASSERT_TRUE(serialize_result.ok()) << serialize_result.status().ToString();
  auto buffer = serialize_result.ValueOrDie();
  
  // 反序列化状态
  auto deserialize_result = IncrementalCompressionStateSerializer::Deserialize(buffer);
  ASSERT_TRUE(deserialize_result.ok()) << deserialize_result.status().ToString();
  auto deserialized_state = deserialize_result.ValueOrDie();
  
  // 验证反序列化后的状态
  ASSERT_TRUE(deserialized_state.dictionary->Equals(*dictionary));
  ASSERT_EQ(deserialized_state.frequency_map.size(), 3);
  ASSERT_EQ(deserialized_state.frequency_map["apple"], 10);
  ASSERT_EQ(deserialized_state.frequency_map["banana"], 20);
  ASSERT_EQ(deserialized_state.frequency_map["cherry"], 30);
  ASSERT_EQ(deserialized_state.version, 1);
}

// 测试文件系统状态管理器
TEST(TestDistributedCompressionStateManager, FileSystem) {
  // 创建一个临时文件路径
  std::string temp_file_path = "test_state.json";
  
  // 创建增量压缩选项
  IncrementalCompressionOptions options;
  options.enable_cross_batch_compression = true;
  options.compression_codec = "zstd";
  options.dictionary_size = 1000;
  
  // 创建文件系统状态管理器
  auto manager_result = DistributedCompressionStateManager::Make(temp_file_path, options);
  ASSERT_TRUE(manager_result.ok()) << manager_result.status().ToString();
  auto manager = manager_result.ValueOrDie();
  
  // 创建一个测试状态
  auto state1 = std::make_shared<IncrementalCompressionState>();
  state1->frequency_map["test"] = 1;
  state1->version = 1;
  
  // 更新状态
  auto update_result = manager->UpdateState(state1);
  ASSERT_TRUE(update_result.ok()) << update_result.status().ToString();
  
  // 获取最新状态
  auto get_result = manager->GetLatestState();
  ASSERT_TRUE(get_result.ok()) << get_result.status().ToString();
  auto state2 = get_result.ValueOrDie();
  
  // 验证状态
  ASSERT_EQ(state2->frequency_map["test"], 1);
  ASSERT_EQ(state2->version, 1);
  
  // 更新状态
  state1->frequency_map["test"] = 2;
  state1->version = 2;
  update_result = manager->UpdateState(state1);
  ASSERT_TRUE(update_result.ok()) << update_result.status().ToString();
  
  // 获取最新状态
  get_result = manager->GetLatestState();
  ASSERT_TRUE(get_result.ok()) << get_result.status().ToString();
  state2 = get_result.ValueOrDie();
  
  // 验证状态
  ASSERT_EQ(state2->frequency_map["test"], 2);
  ASSERT_EQ(state2->version, 2);
  
  // 删除临时文件
  std::remove(temp_file_path.c_str());
}

// 测试分布式增量压缩器
TEST(TestDistributedIncrementalCompressor, Basic) {
  // 创建一个临时文件路径
  std::string temp_file_path = "test_compressor_state.json";
  
  // 创建增量压缩选项
  IncrementalCompressionOptions options;
  options.enable_cross_batch_compression = true;
  options.compression_codec = "zstd";
  options.dictionary_size = 1000;
  
  // 创建一个基本增量压缩器
  auto base_compressor_result = MakeIncrementalCompressor(options);
  ASSERT_TRUE(base_compressor_result.ok()) << base_compressor_result.status().ToString();
  auto base_compressor = base_compressor_result.ValueOrDie();
  
  // 创建文件系统状态管理器
  auto manager_result = DistributedCompressionStateManager::Make(temp_file_path, options);
  ASSERT_TRUE(manager_result.ok()) << manager_result.status().ToString();
  auto manager = manager_result.ValueOrDie();
  
  // 创建分布式增量压缩器
  auto distributed_compressor_result = DistributedIncrementalCompressor::Make(
      std::move(base_compressor), manager);
  ASSERT_TRUE(distributed_compressor_result.ok()) << distributed_compressor_result.status().ToString();
  auto distributed_compressor = distributed_compressor_result.ValueOrDie();
  
  // 初始化压缩器
  auto init_result = distributed_compressor->Init();
  ASSERT_TRUE(init_result.ok()) << init_result.status().ToString();
  
  // 创建一个测试批次
  auto batch = std::make_shared<StringArray>(3, 
    std::vector<std::string>{"apple", "banana", "cherry"},
    nullptr);
  
  // 压缩批次
  std::shared_ptr<Buffer> compressed_batch;
  auto compress_result = distributed_compressor->CompressBatch(*batch, &compressed_batch);
  ASSERT_TRUE(compress_result.ok()) << compress_result.status().ToString();
  
  // 验证压缩后的批次不为空
  ASSERT_NE(compressed_batch, nullptr);
  ASSERT_GT(compressed_batch->size(), 0);
  
  // 删除临时文件
  std::remove(temp_file_path.c_str());
}

// 测试分布式增量解压器
TEST(TestDistributedIncrementalDecompressor, Basic) {
  // 创建一个临时文件路径
  std::string temp_file_path = "test_decompressor_state.json";
  
  // 创建增量压缩选项
  IncrementalCompressionOptions options;
  options.enable_cross_batch_compression = true;
  options.compression_codec = "zstd";
  options.dictionary_size = 1000;
  
  // 创建一个基本增量解压器
  auto base_decompressor_result = MakeIncrementalDecompressor(options);
  ASSERT_TRUE(base_decompressor_result.ok()) << base_decompressor_result.status().ToString();
  auto base_decompressor = base_decompressor_result.ValueOrDie();
  
  // 创建文件系统状态管理器
  auto manager_result = DistributedCompressionStateManager::Make(temp_file_path, options);
  ASSERT_TRUE(manager_result.ok()) << manager_result.status().ToString();
  auto manager = manager_result.ValueOrDie();
  
  // 创建分布式增量解压器
  auto distributed_decompressor_result = DistributedIncrementalDecompressor::Make(
      std::move(base_decompressor), manager);
  ASSERT_TRUE(distributed_decompressor_result.ok()) << distributed_decompressor_result.status().ToString();
  auto distributed_decompressor = distributed_decompressor_result.ValueOrDie();
  
  // 初始化解压器
  auto init_result = distributed_decompressor->Init();
  ASSERT_TRUE(init_result.ok()) << init_result.status().ToString();
  
  // 删除临时文件
  std::remove(temp_file_path.c_str());
}

// 测试多节点状态同步
TEST(TestDistributedCompression, MultiNode) {
  // 创建一个临时文件路径
  std::string temp_file_path = "test_multinode_state.json";
  
  // 创建增量压缩选项
  IncrementalCompressionOptions options;
  options.enable_cross_batch_compression = true;
  options.compression_codec = "zstd";
  options.dictionary_size = 1000;
  
  // 创建第一个节点的状态管理器
  auto manager_result1 = DistributedCompressionStateManager::Make(temp_file_path, options);
  ASSERT_TRUE(manager_result1.ok()) << manager_result1.status().ToString();
  auto manager1 = manager_result1.ValueOrDie();
  
  // 创建第二个节点的状态管理器
  auto manager_result2 = DistributedCompressionStateManager::Make(temp_file_path, options);
  ASSERT_TRUE(manager_result2.ok()) << manager_result2.status().ToString();
  auto manager2 = manager_result2.ValueOrDie();
  
  // 在第一个节点上更新状态
  auto state1 = std::make_shared<IncrementalCompressionState>();
  state1->frequency_map["test"] = 1;
  state1->version = 1;
  auto update_result1 = manager1->UpdateState(state1);
  ASSERT_TRUE(update_result1.ok()) << update_result1.status().ToString();
  
  // 在第二个节点上获取最新状态
  auto get_result2 = manager2->GetLatestState();
  ASSERT_TRUE(get_result2.ok()) << get_result2.status().ToString();
  auto state2 = get_result2.ValueOrDie();
  
  // 验证两个节点的状态一致
  ASSERT_EQ(state2->frequency_map["test"], 1);
  ASSERT_EQ(state2->version, 1);
  
  // 在第二个节点上更新状态
  state2->frequency_map["test"] = 2;
  state2->version = 2;
  auto update_result2 = manager2->UpdateState(state2);
  ASSERT_TRUE(update_result2.ok()) << update_result2.status().ToString();
  
  // 在第一个节点上获取最新状态
  auto get_result1 = manager1->GetLatestState();
  ASSERT_TRUE(get_result1.ok()) << get_result1.status().ToString();
  state1 = get_result1.ValueOrDie();
  
  // 验证两个节点的状态一致
  ASSERT_EQ(state1->frequency_map["test"], 2);
  ASSERT_EQ(state1->version, 2);
  
  // 删除临时文件
  std::remove(temp_file_path.c_str());
}

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}