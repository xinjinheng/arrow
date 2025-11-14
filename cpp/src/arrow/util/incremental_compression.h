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
#include <functional>
#include <memory>
#include <unordered_map>

#include "arrow/buffer.h"
#include "arrow/result.h"
#include "arrow/status.h"
#include "arrow/type_fwd.h"
#include "arrow/util/compression.h"
#include "arrow/util/visibility.h"

namespace arrow {
namespace util {

/// �brief Incremental compression state for a single field or column
struct ARROW_EXPORT IncrementalCompressionState {
  // Dictionary for dictionary-based compression
  std::shared_ptr<Array> dictionary;
  // Frequency statistics for repeating patterns
  std::unordered_map<std::string, int64_t> frequency_map;
  // Compression context (e.g., LZ4/ZSTD streaming context)
  std::shared_ptr<void> compression_context;
  // Decompression context (e.g., LZ4/ZSTD streaming context)
  std::shared_ptr<void> decompression_context;
  int64_t version = 0;  // 版本号
};

// 分布式压缩状态序列化器
class ARROW_EXPORT IncrementalCompressionStateSerializer {
 public:
  // 序列化状态到Buffer
  static Result<std::shared_ptr<Buffer>> Serialize(const IncrementalCompressionState& state);
  // 从Buffer反序列化状态
  static Result<IncrementalCompressionState> Deserialize(const std::shared_ptr<Buffer>& buffer);
};

// 分布式压缩状态管理器
class ARROW_EXPORT DistributedCompressionStateManager {
 public:
  // 初始化状态管理器
  static Result<std::shared_ptr<DistributedCompressionStateManager>> Make(
      const std::string& storage_url, const IncrementalCompressionOptions& options);
  
  // 获取最新状态
  Result<std::shared_ptr<IncrementalCompressionState>> GetLatestState();
  
  // 更新状态
  Status UpdateState(const std::shared_ptr<IncrementalCompressionState>& state);
  
  // 注册状态变化监听器
  Status RegisterListener(std::function<void(const std::shared_ptr<IncrementalCompressionState>&)> listener);
  
  virtual ~DistributedCompressionStateManager() = default;
};

// 分布式增量压缩器
class ARROW_EXPORT DistributedIncrementalCompressor : public IncrementalCompressor {
 public:
  // 创建分布式增量压缩器
  static Result<std::shared_ptr<DistributedIncrementalCompressor>> Make(
      std::unique_ptr<IncrementalCompressor> base_compressor,
      std::shared_ptr<DistributedCompressionStateManager> state_manager);
  
  // 实现IncrementalCompressor的接口
  Status Init() override;
  Status CompressBatch(const Array& batch, std::shared_ptr<Buffer>* out) override;
  Status DecompressBatch(const Buffer& batch, std::shared_ptr<Array>* out) override;
  std::shared_ptr<IncrementalCompressionState> GetState() const override;
  Status SetState(const std::shared_ptr<IncrementalCompressionState>& state) override;
  
 private:
  DistributedIncrementalCompressor(
      std::unique_ptr<IncrementalCompressor> base_compressor,
      std::shared_ptr<DistributedCompressionStateManager> state_manager);
  
  std::unique_ptr<IncrementalCompressor> base_compressor_;
  std::shared_ptr<DistributedCompressionStateManager> state_manager_;
  std::shared_ptr<IncrementalCompressionState> local_state_;
};

// 分布式增量解压器
class ARROW_EXPORT DistributedIncrementalDecompressor : public IncrementalDecompressor {
 public:
  // 创建分布式增量解压器
  static Result<std::shared_ptr<DistributedIncrementalDecompressor>> Make(
      std::unique_ptr<IncrementalDecompressor> base_decompressor,
      std::shared_ptr<DistributedCompressionStateManager> state_manager);
  
  // 实现IncrementalDecompressor的接口
  Status Init() override;
  Status DecompressBatch(const Buffer& batch, std::shared_ptr<Array>* out) override;
  Status CompressBatch(const Array& batch, std::shared_ptr<Buffer>* out) override;
  std::shared_ptr<IncrementalCompressionState> GetState() const override;
  Status SetState(const std::shared_ptr<IncrementalCompressionState>& state) override;
  
 private:
  DistributedIncrementalDecompressor(
      std::unique_ptr<IncrementalDecompressor> base_decompressor,
      std::shared_ptr<DistributedCompressionStateManager> state_manager);
  
  std::unique_ptr<IncrementalDecompressor> base_decompressor_;
  std::shared_ptr<DistributedCompressionStateManager> state_manager_;
  std::shared_ptr<IncrementalCompressionState> local_state_;
};

/// rief Options for incremental compression
struct ARROW_EXPORT IncrementalCompressionOptions {
  /// Base compression codec to use (e.g., LZ4, ZSTD)
  Compression::type codec_type = Compression::LZ4;
  /// Compression level to use
  int compression_level = Codec::UseDefaultCompressionLevel();
  /// Whether to use dictionary compression
  bool use_dictionary = true;
  /// Dictionary size threshold (in bytes) for dictionary compression
  int64_t dictionary_size_threshold = 1024 * 1024;
  /// Frequency map size threshold for pattern recognition
  int frequency_map_size = 10000;
  /// Whether to reset compression state after each batch
  bool reset_state_per_batch = false;
  /// Whether to enable cross-batch compression (dictionary and frequency map sharing)
  bool enable_cross_batch_compression = true;
};

/// rief Incremental compression engine
class ARROW_EXPORT IncrementalCompressor {
 public:
  virtual ~IncrementalCompressor() = default;

  /// rief Compress a RecordBatch incrementally, using previous state
  /// \param[in] batch The RecordBatch to compress
  /// \param[out] compressed_buffer The buffer to store compressed data
  /// eturn Result containing the number of bytes written to compressed_buffer
  virtual Result<int64_t> CompressBatch(const RecordBatch& batch,
                                        uint8_t* compressed_buffer,
                                        int64_t buffer_len) = 0;

  /// rief Decompress a compressed RecordBatch incrementally, using previous state
  /// \param[in] compressed_buffer The compressed data buffer
  /// \param[in] buffer_len The length of the compressed data buffer
  /// \param[out] batch The decompressed RecordBatch
  /// eturn Status indicating success or failure
  virtual Result<std::shared_ptr<RecordBatch>> DecompressBatch(const uint8_t* compressed_buffer,
                                                               int64_t buffer_len) = 0;

  /// rief Get the maximum compressed length for a RecordBatch
  /// \param[in] batch The RecordBatch to compress
  /// eturn Result containing the maximum compressed length
  virtual Result<int64_t> MaxCompressedLen(const RecordBatch& batch) = 0;

  /// rief Reset the compression state
  virtual Status Reset() = 0;

  /// rief Get the current compression state
  virtual std::shared_ptr<IncrementalCompressionState> GetState() const = 0;

  /// rief Set the compression state
  virtual Status SetState(const std::shared_ptr<IncrementalCompressionState>& state) = 0;
};

/// rief Create an incremental compressor with the given options
ARROW_EXPORT Result<std::unique_ptr<IncrementalCompressor>> MakeIncrementalCompressor(
    const IncrementalCompressionOptions& options);

/// rief Create an incremental compressor with the given base codec
ARROW_EXPORT Result<std::unique_ptr<IncrementalCompressor>> MakeIncrementalCompressor(
    const std::shared_ptr<Codec>& base_codec,
    const IncrementalCompressionOptions& options);

}  // namespace util
}  // namespace arrow
