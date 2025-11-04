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

#include "arrow/transaction/transaction_manager.h"
#include "arrow/transaction/lock_manager.h"
#include "arrow/transaction/memory_manager.h"
#include "arrow/util/mutex.h"

namespace arrow {
namespace transaction {

// TransactionImpl implementation

TransactionImpl::TransactionImpl(TransactionId id, IsolationLevel isolation_level,
                               std::shared_ptr<MemoryManager> memory_manager,
                               std::shared_ptr<LockManager> lock_manager,
                               std::shared_ptr<TransactionManager> manager)
    : id_(id),
      isolation_level_(isolation_level),
      active_(true),
      committed_(false),
      aborted_(false),
      memory_manager_(std::move(memory_manager)),
      lock_manager_(std::move(lock_manager)),
      manager_(std::move(manager)) {
}

TransactionId TransactionImpl::id() const {
  return id_;
}

IsolationLevel TransactionImpl::isolation_level() const {
  return isolation_level_;
}

bool TransactionImpl::is_active() const {
  return active_;
}

bool TransactionImpl::is_committed() const {
  return committed_;
}

bool TransactionImpl::is_aborted() const {
  return aborted_;
}

Status TransactionImpl::GetTable(const std::string& name, std::shared_ptr<Table>* out) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Check local changes first
  auto local_it = local_changes_.find(name);
  if (local_it != local_changes_.end()) {
    *out = local_it->second;
    return Status::OK();
  }

  // Check global tables
  return manager_->GetTable(name, out);
}

Status TransactionImpl::PutTable(const std::string& name, const std::shared_ptr<Table>& table) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Acquire write lock if not already held
  auto lock_it = acquired_locks_.find(name);
  if (lock_it == acquired_locks_.end() || lock_it->second != kExclusiveLock) {
    ARROW_RETURN_NOT_OK(AcquireLock(name, kExclusiveLock));
  }

  // Create a copy of the table in transaction-local memory
  std::shared_ptr<Table> local_table;
  ARROW_RETURN_NOT_OK(memory_manager_->CopyTable(table, &local_table));

  // Store in local changes
  local_changes_[name] = local_table;

  return Status::OK();
}

Status TransactionImpl::DeleteTable(const std::string& name) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Acquire write lock if not already held
  auto lock_it = acquired_locks_.find(name);
  if (lock_it == acquired_locks_.end() || lock_it->second != kExclusiveLock) {
    ARROW_RETURN_NOT_OK(AcquireLock(name, kExclusiveLock));
  }

  // Mark as deleted in local changes
  local_changes_[name] = nullptr;

  return Status::OK();
}

Status TransactionImpl::Commit() {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  std::lock_guard<std::mutex> lock(memory_manager_->mutex());

  // Apply all local changes to global tables
  for (const auto& entry : local_changes_) {
    const std::string& name = entry.first;
    const std::shared_ptr<Table>& table = entry.second;

    if (table == nullptr) {
      ARROW_RETURN_NOT_OK(manager_->DeleteTable(name));
    } else {
      ARROW_RETURN_NOT_OK(manager_->PutTable(name, table));
    }
  }

  // Release all locks
  for (const auto& entry : acquired_locks_) {
    ARROW_RETURN_NOT_OK(lock_manager_->ReleaseLock(entry.first, id_));
  }

  // Update transaction status
  active_ = false;
  committed_ = true;

  return Status::OK();
}

Status TransactionImpl::Abort() {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Release all locks
  for (const auto& entry : acquired_locks_) {
    ARROW_RETURN_NOT_OK(lock_manager_->ReleaseLock(entry.first, id_));
  }

  // Update transaction status
  active_ = false;
  aborted_ = true;

  // Local changes will be automatically cleaned up

  return Status::OK();
}

Status TransactionImpl::CreateSnapshot(SnapshotId* out) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Create a snapshot of all local and global tables
  std::unordered_map<std::string, std::shared_ptr<Table>> snapshot_tables;

  // First add all global tables
  std::shared_ptr<Table> global_table;
  for (const auto& entry : manager_->global_tables_) {
    snapshot_tables[entry.first] = entry.second;
  }

  // Then apply local changes
  for (const auto& entry : local_changes_) {
    snapshot_tables[entry.first] = entry.second;
  }

  // Create a consolidated table (this is a simplification - in reality we might need to handle multiple tables)
  // For now, let's just take the first table
  if (snapshot_tables.empty()) {
    return Status::Invalid("No tables to snapshot");
  }

  std::shared_ptr<Table> snapshot = snapshot_tables.begin()->second;
  return manager_->CreateSnapshot(snapshot_tables.begin()->first, out);
}

Status TransactionImpl::GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  return manager_->GetSnapshot(id, out);
}

Status TransactionImpl::AcquireLock(const std::string& table_name, LockType type) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  // Check if we already hold the lock or a stronger lock
  auto lock_it = acquired_locks_.find(table_name);
  if (lock_it != acquired_locks_.end()) {
    LockType current_lock = lock_it->second;
    if ((current_lock == kExclusiveLock) ||
        (type == kSharedLock && current_lock == kSharedLock)) {
      return Status::OK();
    }
    // Need to upgrade lock
    ARROW_RETURN_NOT_OK(lock_manager_->UpgradeLock(table_name, id_, type));
  } else {
    // Acquire new lock
    ARROW_RETURN_NOT_OK(lock_manager_->AcquireLock(table_name, id_, type));
  }

  acquired_locks_[table_name] = type;
  return Status::OK();
}

Status TransactionImpl::ReleaseLock(const std::string& table_name) {
  if (!active_) {
    return Status::Invalid("Transaction is not active");
  }

  auto lock_it = acquired_locks_.find(table_name);
  if (lock_it == acquired_locks_.end()) {
    return Status::Invalid("Lock not held for table: " + table_name);
  }

  ARROW_RETURN_NOT_OK(lock_manager_->ReleaseLock(table_name, id_));
  acquired_locks_.erase(lock_it);

  return Status::OK();
}

// TransactionManagerImpl implementation

TransactionManagerImpl::TransactionManagerImpl(
    std::shared_ptr<MemoryManager> memory_manager,
    std::shared_ptr<LockManager> lock_manager)
    : memory_manager_(std::move(memory_manager)),
      lock_manager_(std::move(lock_manager)),
      next_transaction_id_(1),
      next_snapshot_id_(1) {
}

Result<std::shared_ptr<TransactionManager>> TransactionManager::Make(
    const std::shared_ptr<MemoryManager>& memory_manager,
    const std::shared_ptr<LockManager>& lock_manager) {
  if (!memory_manager) {
    return Status::Invalid("Memory manager is null");
  }
  if (!lock_manager) {
    return Status::Invalid("Lock manager is null");
  }
  return std::make_shared<TransactionManagerImpl>(memory_manager, lock_manager);
}

Status TransactionManagerImpl::BeginTransaction(IsolationLevel isolation_level,
                                               std::shared_ptr<Transaction>* out) {
  std::lock_guard<std::mutex> lock(mutex_);

  TransactionId id = next_transaction_id_++;
  auto transaction = std::make_shared<TransactionImpl>(id, isolation_level,
                                                      memory_manager_, lock_manager_,
                                                      shared_from_this());

  transactions_[id] = transaction;
  *out = transaction;

  return Status::OK();
}

Status TransactionManagerImpl::CommitTransaction(TransactionId id) {
  std::shared_ptr<Transaction> transaction;
  { 
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = transactions_.find(id);
    if (it == transactions_.end()) {
      return Status::Invalid("Transaction not found: " + std::to_string(id));
    }
    transaction = it->second;
  }

  ARROW_RETURN_NOT_OK(transaction->Commit());

  std::lock_guard<std::mutex> lock(mutex_);
  transactions_.erase(id);

  return Status::OK();
}

Status TransactionManagerImpl::AbortTransaction(TransactionId id) {
  std::shared_ptr<Transaction> transaction;
  { 
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = transactions_.find(id);
    if (it == transactions_.end()) {
      return Status::Invalid("Transaction not found: " + std::to_string(id));
    }
    transaction = it->second;
  }

  ARROW_RETURN_NOT_OK(transaction->Abort());

  std::lock_guard<std::mutex> lock(mutex_);
  transactions_.erase(id);

  return Status::OK();
}

Status TransactionManagerImpl::GetTransaction(TransactionId id, std::shared_ptr<Transaction>* out) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = transactions_.find(id);
  if (it == transactions_.end()) {
    return Status::Invalid("Transaction not found: " + std::to_string(id));
  }
  *out = it->second;
  return Status::OK();
}

std::shared_ptr<MemoryManager> TransactionManagerImpl::memory_manager() const {
  return memory_manager_;
}

std::shared_ptr<LockManager> TransactionManagerImpl::lock_manager() const {
  return lock_manager_;
}

Status TransactionManagerImpl::GetTable(const std::string& name, std::shared_ptr<Table>* out) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = global_tables_.find(name);
  if (it == global_tables_.end()) {
    return Status::Invalid("Table not found: " + name);
  }
  *out = it->second;
  return Status::OK();
}

Status TransactionManagerImpl::PutTable(const std::string& name, const std::shared_ptr<Table>& table) {
  std::lock_guard<std::mutex> lock(mutex_);
  global_tables_[name] = table;
  return Status::OK();
}

Status TransactionManagerImpl::DeleteTable(const std::string& name) {
  std::lock_guard<std::mutex> lock(mutex_);
  global_tables_.erase(name);
  return Status::OK();
}

Status TransactionManagerImpl::CreateSnapshot(const std::string& table_name, SnapshotId* out) {
  std::lock_guard<std::mutex> lock(mutex_);

  // Find the table
  auto table_it = global_tables_.find(table_name);
  if (table_it == global_tables_.end()) {
    return Status::Invalid("Table not found: " + table_name);
  }

  // Create a snapshot (copy-on-write)
  std::shared_ptr<Table> snapshot;
  ARROW_RETURN_NOT_OK(memory_manager_->CreateSnapshot(table_it->second, &snapshot));

  // Store the snapshot
  SnapshotId id = next_snapshot_id_++;
  snapshots_[id] = snapshot;
  *out = id;

  return Status::OK();
}

Status TransactionManagerImpl::GetSnapshot(SnapshotId id, std::shared_ptr<Table>* out) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = snapshots_.find(id);
  if (it == snapshots_.end()) {
    return Status::Invalid("Snapshot not found: " + std::to_string(id));
  }
  *out = it->second;
  return Status::OK();
}

Status TransactionManagerImpl::DeleteSnapshot(SnapshotId id) {
  std::lock_guard<std::mutex> lock(mutex_);
  snapshots_.erase(id);
  return Status::OK();
}

}  // namespace transaction
}  // namespace arrow