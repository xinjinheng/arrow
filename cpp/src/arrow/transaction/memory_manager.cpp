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

#include "arrow/transaction/memory_manager.h"
#include "arrow/buffer.h"
#include "arrow/c/bridge.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/util/mutex.h"
#include "arrow/util/checked_cast.h"

namespace arrow {
namespace transaction {

// MemoryManagerImpl implementation

MemoryManagerImpl::MemoryManagerImpl(MemoryPool* pool)
    : pool_(pool),
      next_memory_id_(1) {
}

MemoryManagerImpl::~MemoryManagerImpl() {
  // Clean up all memory
  std::lock_guard<std::mutex> lock(mutex_);
  memory_map_.clear();
  transaction_memory_.clear();
}

Result<std::shared_ptr<MemoryManager>> MemoryManager::Make(MemoryPool* pool) {
  if (!pool) {
    pool = default_memory_pool();
  }
  return std::make_shared<MemoryManagerImpl>(pool);
}

MemoryId MemoryManagerImpl::GetMemoryId(const std::shared_ptr<Buffer>& buffer) const {
  // We'll use the buffer's address as a temporary memory ID
  // In a real implementation, we would use a more robust mechanism
  return reinterpret_cast<MemoryId>(buffer->data());
}

Status MemoryManagerImpl::CreateBufferFromMemoryId(MemoryId id, std::shared_ptr<Buffer>* out) {
  std::lock_guard<std::mutex> lock(mutex_);

  auto it = memory_map_.find(id);
  if (it == memory_map_.end()) {
    return Status::Invalid("Memory not found for ID: " + std::to_string(id));
  }

  // Create a new buffer that shares the same memory but has our custom deleter
  std::shared_ptr<Buffer> buffer = std::make_shared<Buffer>(
      it->second->buffer->data(),
      it->second->buffer->size(),
      [this, id](const uint8_t* data) {
        // This deleter will be called when the buffer is destroyed
        // We'll decrement the reference count
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = memory_map_.find(id);
        if (it != memory_map_.end()) {
          int32_t new_count = --it->second->ref_count;
          if (new_count <= 0 && !it->second->is_locked) {
            memory_map_.erase(it);
          }
        }
      },
      pool_);

  *out = buffer;
  return Status::OK();
}

Status MemoryManagerImpl::AllocateBuffer(int64_t size, std::shared_ptr<Buffer>* out, TransactionId owner) {
  std::lock_guard<std::mutex> lock(mutex_);

  // Allocate memory using the specified pool
  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Buffer> buffer, AllocateBuffer(size, pool_));

  // Create a memory reference count entry
  MemoryId id = next_memory_id_++;
  auto ref_count = std::make_unique<MemoryRefCount>(buffer, owner);

  // Store the memory reference
  memory_map_[id] = std::move(ref_count);

  // If this is for a transaction, track it
  if (owner != 0) {
    transaction_memory_[owner].push_back(id);
  }

  // Create a buffer with our custom deleter
  std::shared_ptr<Buffer> managed_buffer = std::make_shared<Buffer>(
      buffer->data(),
      buffer->size(),
      [this, id](const uint8_t* data) {
        // This deleter will be called when the buffer is destroyed
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = memory_map_.find(id);
        if (it != memory_map_.end()) {
          int32_t new_count = --it->second->ref_count;
          if (new_count <= 0 && !it->second->is_locked) {
            memory_map_.erase(it);
          }
        }
      },
      pool_);

  *out = managed_buffer;
  return Status::OK();
}

Status MemoryManagerImpl::CreateReference(const std::shared_ptr<Buffer>& buffer, std::shared_ptr<Buffer>* out) {
  std::lock_guard<std::mutex> lock(mutex_);

  MemoryId id = GetMemoryId(buffer);
  auto it = memory_map_.find(id);
  if (it == memory_map_.end()) {
    // This buffer wasn't allocated by us, create a new entry
    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Buffer> copy, DeepCopyBuffer(buffer, nullptr));
    return AllocateBuffer(copy->size(), out);
  }

  // Increment the reference count
  it->second->ref_count++;

  // Create a new buffer with the same memory and our custom deleter
  std::shared_ptr<Buffer> ref_buffer = std::make_shared<Buffer>(
      buffer->data(),
      buffer->size(),
      [this, id](const uint8_t* data) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = memory_map_.find(id);
        if (it != memory_map_.end()) {
          int32_t new_count = --it->second->ref_count;
          if (new_count <= 0 && !it->second->is_locked) {
            memory_map_.erase(it);
          }
        }
      },
      pool_);

  *out = ref_buffer;
  return Status::OK();
}

Status MemoryManagerImpl::ReleaseBuffer(const std::shared_ptr<Buffer>& buffer) {
  std::lock_guard<std::mutex> lock(mutex_);

  MemoryId id = GetMemoryId(buffer);
  auto it = memory_map_.find(id);
  if (it == memory_map_.end()) {
    // This buffer wasn't allocated by us, do nothing
    return Status::OK();
  }

  // Decrement the reference count
  int32_t new_count = --it->second->ref_count;
  if (new_count <= 0 && !it->second->is_locked) {
    memory_map_.erase(it);
  }

  return Status::OK();
}

Status MemoryManagerImpl::CreateSnapshot(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) {
  // For now, we'll just create a deep copy
  // In a real implementation, we would use copy-on-write
  return CopyTable(table, out);
}

Status MemoryManagerImpl::CopyTable(const std::shared_ptr<Table>& table, std::shared_ptr<Table>* out) {
  std::vector<std::shared_ptr<RecordBatch>> copied_batches;

  for (const auto& batch : table->batches()) {
    copied_batches.push_back(DeepCopyRecordBatch(batch));
  }

  *out = Table::Make(table->schema(), copied_batches);
  return Status::OK();
}

std::shared_ptr<RecordBatch> MemoryManagerImpl::DeepCopyRecordBatch(const std::shared_ptr<RecordBatch>& batch) {
  std::vector<std::shared_ptr<Array>> copied_columns;

  for (int i = 0; i < batch->num_columns(); i++) {
    const std::shared_ptr<Array>& column = batch->column(i);
    std::shared_ptr<ArrayData> copied_data = column->data()->Copy();
    copied_columns.push_back(MakeArray(copied_data));
  }

  return RecordBatch::Make(batch->schema(), batch->num_rows(), copied_columns);
}

Status MemoryManagerImpl::DeepCopyBuffer(const std::shared_ptr<Buffer>& buffer, std::shared_ptr<Buffer>* out) {
  std::shared_ptr<Buffer> copy;
  ARROW_RETURN_NOT_OK(AllocateBuffer(buffer->size(), &copy));
  std::memcpy(copy->mutable_data(), buffer->data(), buffer->size());
  if (out) {
    *out = copy;
  }
  return Status::OK();
}

Status MemoryManagerImpl::LockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) {
  std::lock_guard<std::mutex> lock(mutex_);

  MemoryId id = GetMemoryId(buffer);
  auto it = memory_map_.find(id);
  if (it == memory_map_.end()) {
    return Status::Invalid("Memory not found for buffer");
  }

  it->second->is_locked = true;
  return Status::OK();
}

Status MemoryManagerImpl::UnlockMemory(const std::shared_ptr<Buffer>& buffer, TransactionId transaction_id) {
  std::lock_guard<std::mutex> lock(mutex_);

  MemoryId id = GetMemoryId(buffer);
  auto it = memory_map_.find(id);
  if (it == memory_map_.end()) {
    return Status::Invalid("Memory not found for buffer");
  }

  it->second->is_locked = false;
  
  // If ref count is zero, clean up the memory
  if (it->second->ref_count <= 0) {
    memory_map_.erase(it);
  }

  return Status::OK();
}

Status MemoryManagerImpl::RollbackTransaction(TransactionId transaction_id) {
  std::lock_guard<std::mutex> lock(mutex_);

  auto it = transaction_memory_.find(transaction_id);
  if (it == transaction_memory_.end()) {
    return Status::OK(); // No memory to rollback
  }

  // Release all memory associated with this transaction
  for (MemoryId id : it->second) {
    auto mem_it = memory_map_.find(id);
    if (mem_it != memory_map_.end()) {
      // If this memory is only used by this transaction, free it
      if (mem_it->second->ref_count <= 1 && mem_it->second->owner_transaction == transaction_id) {
        memory_map_.erase(mem_it);
      } else {
        // Otherwise, just decrement the reference count
        mem_it->second->ref_count--;
        mem_it->second->owner_transaction = 0; // No longer owned by this transaction
      }
    }
  }

  // Remove the transaction from the map
  transaction_memory_.erase(it);

  return Status::OK();
}

MemoryPool* MemoryManagerImpl::memory_pool() const {
  return pool_;
}

std::mutex& MemoryManagerImpl::mutex() const {
  return mutex_;
}

}  // namespace transaction
}  // namespace arrow