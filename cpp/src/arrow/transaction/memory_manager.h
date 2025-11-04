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

#include <atomic>
#include <memory>
#include <unordered_map>
#include <vector>

#include "arrow/buffer.h"
#include "arrow/record_batch.h"
#include "arrow/status.h"
#include "arrow/table.h"
#include "arrow/util/mutex.h"

namespace arrow {
namespace transaction {

using TransactionId = int64_t;
using MemoryId = int64_t;

// Memory reference count information
struct MemoryRefCount {
  std::shared_ptr<Buffer> buffer;
  std::atomic<int32_t> ref_count;
  std::atomic<bool> is_locked;
  TransactionId owner_transaction;

  MemoryRefCount(std::shared_ptr<Buffer> buf, TransactionId owner)
      : buffer(std::move(buf)),
        ref_count(1),
        is_locked(false),
        owner_transaction(owner) {
  }
};

// Memory manager interface
class ARROW_EXPORT MemoryManager {
public:
  virtual ~MemoryManager() = default;

  static Result<std::shared_ptr<MemoryManager>> Make(MemoryPool* pool = default_memory_pool());

  // Allocate memory for a buffer
  virtual Status AllocateBuffer(int64_t size, std::shared_ptr<Buffer>* out, TransactionId owner = 0) = 0;

  // Create a reference to an existing buffer (increments ref count)
  virtual Status CreateReference(const std::shared_ptr<Buffer>& buffer, std::shared_ptr<Buffer>* out) = 0;

  // Release a reference to a buffer (decrements ref count)
  virtual Status ReleaseBuffer(const std::shared_ptr<Buffer>& buffer) = 0;

  // Create a snapshot of a table (copy-on-write)
  virtual Status CreateSnapshot(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) = 0;

  // Copy a table (deep copy)
  virtual Status CopyTable(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) = 0;

  // Lock memory for a transaction (prevents garbage collection)
  virtual Status LockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) = 0;

  // Unlock memory for a transaction
  virtual Status UnlockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) = 0;

  // Rollback memory changes for a transaction
  virtual Status RollbackTransaction(TransactionId transaction_id) = 0;

  // Get the memory pool used by this manager
  virtual MemoryPool* memory_pool() const = 0;

  // Get the mutex for thread safety
  virtual std::mutex& mutex() const = 0;

protected:
  MemoryManager() = default;
};

// Concrete memory manager implementation
class ARROW_EXPORT MemoryManagerImpl : public MemoryManager {
public:
  MemoryManagerImpl(MemoryPool* pool);
  ~MemoryManagerImpl() override;

  Status AllocateBuffer(int64_t size, std::shared_ptr<Buffer>* out, TransactionId owner = 0) override;
  Status CreateReference(const std::shared_ptr<Buffer>& buffer, std::shared_ptr<Buffer>* out) override;
  Status ReleaseBuffer(const std::shared_ptr<Buffer>& buffer) override;
  Status CreateSnapshot(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) override;
  Status CopyTable(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) override;
  Status LockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) override;
  Status UnlockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) override;
  Status RollbackTransaction(TransactionId transaction_id) override;
  MemoryPool* memory_pool() const override;
  std::mutex& mutex() const override;

private:
  // Helper methods
  MemoryId GetMemoryId(const std::shared_ptr<Buffer>& buffer) const;
  Status CreateBufferFromMemoryId(MemoryId id, std::shared_ptr<Buffer>* out);
  Status DeepCopyBuffer(const std::shared_ptr<Buffer>& buffer, std::shared_ptr<Buffer>* out);
  std::shared_ptr<RecordBatch> DeepCopyRecordBatch(const std::shared_ptr<RecordBatch>& batch);

  mutable std::mutex mutex_;
  MemoryPool* pool_;
  std::atomic<MemoryId> next_memory_id_;
  std::unordered_map<MemoryId, std::unique_ptr<MemoryRefCount>> memory_map_;
  std::unordered_map<TransactionId, std::vector<MemoryId>> transaction_memory_;
};

}  // namespace transaction
}  // namespace arrow