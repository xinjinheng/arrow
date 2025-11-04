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

#include "arrow/record_batch.h"
#include "arrow/status.h"
#include "arrow/table.h"
#include "arrow/transaction/isolation_level.h"
#include "arrow/transaction/lock_manager.h"
#include "arrow/transaction/memory_manager.h"

namespace arrow {
namespace transaction {

class Transaction;
class TransactionManager;

using TransactionId = int64_t;
using SnapshotId = int64_t;

// Transaction interface
class ARROW_EXPORT Transaction {
public:
  virtual ~Transaction() = default;

  virtual TransactionId id() const = 0;
  virtual IsolationLevel isolation_level() const = 0;
  virtual bool is_active() const = 0;
  virtual bool is_committed() const = 0;
  virtual bool is_aborted() const = 0;

  // Data access methods
  virtual Status GetTable(const std::string& name, std::shared_ptr<Table>* out) = 0;
  virtual Status PutTable(const std::string& name, const std::shared_ptr<Table>& table) = 0;
  virtual Status DeleteTable(const std::string& name) = 0;

  // Transaction lifecycle methods
  virtual Status Commit() = 0;
  virtual Status Abort() = 0;

  // Snapshot methods
  virtual Status CreateSnapshot(SnapshotId* out) = 0;
  virtual Status GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) = 0;

  // Locking methods
  virtual Status AcquireLock(const std::string& table_name, LockType type) = 0;
  virtual Status ReleaseLock(const std::string& table_name) = 0;
};

// Transaction manager interface
class ARROW_EXPORT TransactionManager {
public:
  virtual ~TransactionManager() = default;

  static Result<std::shared_ptr<TransactionManager>> Make(
      const std::shared_ptr<MemoryManager>& memory_manager,
      const std::shared_ptr<LockManager>& lock_manager);

  virtual Status BeginTransaction(IsolationLevel isolation_level,
                                 std::shared_ptr<Transaction>* out) = 0;
  virtual Status CommitTransaction(TransactionId id) = 0;
  virtual Status AbortTransaction(TransactionId id) = 0;
  virtual Status GetTransaction(TransactionId id, std::shared_ptr<Transaction>* out) = 0;

  // Memory management methods
  virtual std::shared_ptr<MemoryManager> memory_manager() const = 0;
  virtual std::shared_ptr<LockManager> lock_manager() const = 0;

  // Global data access methods
  virtual Status GetTable(const std::string& name, std::shared_ptr<Table>* out) = 0;
  virtual Status PutTable(const std::string& name, const std::shared_ptr<Table>& table) = 0;
  virtual Status DeleteTable(const std::string& name) = 0;

  // Snapshot management
  virtual Status CreateSnapshot(const std::string& table_name, SnapshotId* out) = 0;
  virtual Status GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) = 0;
  virtual Status DeleteSnapshot(SnapshotId id) = 0;

protected:
  TransactionManager() = default;
};

// Concrete transaction implementation
class ARROW_EXPORT TransactionImpl : public Transaction {
public:
  TransactionImpl(TransactionId id, IsolationLevel isolation_level,
                 std::shared_ptr<MemoryManager> memory_manager,
                 std::shared_ptr<LockManager> lock_manager,
                 std::shared_ptr<TransactionManager> manager);

  TransactionId id() const override;
  IsolationLevel isolation_level() const override;
  bool is_active() const override;
  bool is_committed() const override;
  bool is_aborted() const override;

  Status GetTable(const std::string& name, std::shared_ptr<Table>* out) override;
  Status PutTable(const std::string& name, const std::shared_ptr<Table>& table) override;
  Status DeleteTable(const std::string& name) override;

  Status Commit() override;
  Status Abort() override;

  Status CreateSnapshot(SnapshotId* out) override;
  Status GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) override;

  Status AcquireLock(const std::string& table_name, LockType type) override;
  Status ReleaseLock(const std::string& table_name) override;

private:
  TransactionId id_;
  IsolationLevel isolation_level_;
  std::atomic<bool> active_;
  std::atomic<bool> committed_;
  std::atomic<bool> aborted_;
  std::shared_ptr<MemoryManager> memory_manager_;
  std::shared_ptr<LockManager> lock_manager_;
  std::shared_ptr<TransactionManager> manager_;
  std::unordered_map<std::string, std::shared_ptr<Table>> local_changes_;
  std::unordered_map<std::string, LockType> acquired_locks_;
};

// Concrete transaction manager implementation
class ARROW_EXPORT TransactionManagerImpl : public TransactionManager {
public:
  TransactionManagerImpl(std::shared_ptr<MemoryManager> memory_manager,
                        std::shared_ptr<LockManager> lock_manager);

  Status BeginTransaction(IsolationLevel isolation_level,
                         std::shared_ptr<Transaction>* out) override;
  Status CommitTransaction(TransactionId id) override;
  Status AbortTransaction(TransactionId id) override;
  Status GetTransaction(TransactionId id, std::shared_ptr<Transaction>* out) override;

  std::shared_ptr<MemoryManager> memory_manager() const override;
  std::shared_ptr<LockManager> lock_manager() const override;

  Status GetTable(const std::string& name, std::shared_ptr<Table>* out) override;
  Status PutTable(const std::string& name, const std::shared_ptr<Table>& table) override;
  Status DeleteTable(const std::string& name) override;

  Status CreateSnapshot(const std::string& table_name, SnapshotId* out) override;
  Status GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) override;
  Status DeleteSnapshot(SnapshotId id) override;

private:
  std::shared_ptr<MemoryManager> memory_manager_;
  std::shared_ptr<LockManager> lock_manager_;
  std::atomic<TransactionId> next_transaction_id_;
  std::atomic<SnapshotId> next_snapshot_id_;
  std::unordered_map<TransactionId, std::shared_ptr<Transaction>> transactions_;
  std::unordered_map<std::string, std::shared_ptr<Table>> global_tables_;
  std::unordered_map<SnapshotId, std::shared_ptr<Table>> snapshots_;
  mutable std::mutex mutex_;
};

}  // namespace transaction
}  // namespace arrow