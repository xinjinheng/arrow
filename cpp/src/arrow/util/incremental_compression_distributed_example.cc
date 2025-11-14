#include <iostream>
#include <string>
#include <vector>

#include "arrow/array.h"
#include "arrow/array/array_string.h"
#include "arrow/util/compression.h"
#include "arrow/util/incremental_compression.h"

using namespace arrow;
using namespace arrow::util;
using namespace arrow::compute;

// 节点类，用于演示分布式环境中的节点
class Node {
 public:
  Node(const std::string& name, const std::string& storage_url) {
    name_ = name;
    storage_url_ = storage_url;
  }

  Status Init() {
    // 创建增量压缩选项
    IncrementalCompressionOptions options;
    options.enable_cross_batch_compression = true;
    options.compression_codec = "zstd";
    options.dictionary_size = 1000;

    // 创建基本增量压缩器
    ARROW_ASSIGN_OR_RAISE(auto base_compressor, MakeIncrementalCompressor(options));

    // 创建文件系统状态管理器
    ARROW_ASSIGN_OR_RAISE(auto state_manager, 
                         DistributedCompressionStateManager::Make(storage_url_, options));

    // 创建分布式增量压缩器
    ARROW_ASSIGN_OR_RAISE(compressor_, 
                         DistributedIncrementalCompressor::Make(std::move(base_compressor), state_manager));

    // 初始化压缩器
    ARROW_RETURN_NOT_OK(compressor_->Init());

    return Status::OK();
  }

  Status CompressBatch(const Array& batch) {
    std::shared_ptr<Buffer> compressed_batch;
    ARROW_RETURN_NOT_OK(compressor_->CompressBatch(batch, &compressed_batch));
    
    auto state = compressor_->GetState();
    std::cout << name_ << ": Compressed batch, current state version: " << state->version << std::endl;
    std::cout << name_ << ": Dictionary size: " << (state->dictionary ? state->dictionary->length() : 0) << std::endl;
    std::cout << name_ << ": Frequency map size: " << state->frequency_map.size() << std::endl;
    
    return Status::OK();
  }

 private:
  std::string name_;
  std::string storage_url_;
  std::shared_ptr<DistributedIncrementalCompressor> compressor_;
};

int main() {
  // 创建一个临时文件路径作为集中式存储
  std::string storage_url = "test_distributed_example.json";

  // 创建节点A和节点B
  Node node_a("Node A", storage_url);
  Node node_b("Node B", storage_url);

  // 初始化节点
  auto status_a = node_a.Init();
  if (!status_a.ok()) {
    std::cerr << "Failed to initialize Node A: " << status_a.ToString() << std::endl;
    return 1;
  }

  auto status_b = node_b.Init();
  if (!status_b.ok()) {
    std::cerr << "Failed to initialize Node B: " << status_b.ToString() << std::endl;
    return 1;
  }

  // 节点A压缩第一个批次
  std::cout << "=== Node A compressing batch 1 ===" << std::endl;
  auto batch1 = std::make_shared<StringArray>(3, 
    std::vector<std::string>{"apple", "banana", "cherry"},
    nullptr);
  status_a = node_a.CompressBatch(*batch1);
  if (!status_a.ok()) {
    std::cerr << "Node A failed to compress batch 1: " << status_a.ToString() << std::endl;
    return 1;
  }

  // 节点B压缩第二个批次
  std::cout << "\n=== Node B compressing batch 2 ===" << std::endl;
  auto batch2 = std::make_shared<StringArray>(3, 
    std::vector<std::string>{"banana", "cherry", "date"},
    nullptr);
  status_b = node_b.CompressBatch(*batch2);
  if (!status_b.ok()) {
    std::cerr << "Node B failed to compress batch 2: " << status_b.ToString() << std::endl;
    return 1;
  }

  // 节点A压缩第三个批次
  std::cout << "\n=== Node A compressing batch 3 ===" << std::endl;
  auto batch3 = std::make_shared<StringArray>(3, 
    std::vector<std::string>{"cherry", "date", "elderberry"},
    nullptr);
  status_a = node_a.CompressBatch(*batch3);
  if (!status_a.ok()) {
    std::cerr << "Node A failed to compress batch 3: " << status_a.ToString() << std::endl;
    return 1;
  }

  // 节点B压缩第四个批次
  std::cout << "\n=== Node B compressing batch 4 ===" << std::endl;
  auto batch4 = std::make_shared<StringArray>(3, 
    std::vector<std::string>{"date", "elderberry", "fig"},
    nullptr);
  status_b = node_b.CompressBatch(*batch4);
  if (!status_b.ok()) {
    std::cerr << "Node B failed to compress batch 4: " << status_b.ToString() << std::endl;
    return 1;
  }

  // 删除临时文件
  std::remove(storage_url.c_str());

  std::cout << "\n=== Distributed compression example completed successfully ===" << std::endl;
  return 0;
}