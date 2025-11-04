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
#include <set>

#include "arrow/status.h"
#include "arrow/transaction/isolation_level.h"
#include "arrow/util/mutex.h"

namespace arrow {
namespace transaction {

using TransactionId = int64_t;

// Lock types
enum LockType {
  kSharedLock,    // Read lock
  kExclusiveLock, // Write lock
  kIntentShared,  // Intent to read (for hierarchical locking)
  kIntentExclusive // Intent to write (for hierarchical locking)
};

// Lock compatibility matrix
constexpr bool kLockCompatibility[4][4] = {
  // Shared, Exclusive, IntentShared, IntentExclusive
  {true,  false, true,  true},   // Shared
  {false, false, false, false},  // Exclusive
  {true,  false, true,  true},   // IntentShared
  {true,  false, true,  false}   // IntentExclusive
};

// Lock request
struct LockRequest {
  TransactionId transaction_id;
  LockType type;
  bool granted;
};

// Lock information for a resource
struct LockInfo {
  std::vector<LockRequest> requests;
  int shared_count;
  bool has_exclusive;
  bool has_intent_shared;
  bool has_intent_exclusive;
};

// Resource identifier for nested data
struct ResourceId {
  std::string table_name;
  std::string column_name;
  int64_t row_group_id;
  int64_t element_id;

  // For simplicity, we'll use a string representation for hashing
  std::string ToString() const {
    return table_name + ":" + column_name + ":" + std::to_string(row_group_id) + ":" + std::to_string(element_id);
  }
};

// Hash function for ResourceId
struct ResourceIdHash {
  std::size_t operator()(const ResourceId& rid) const {
    return std::hash<std::string>()(rid.ToString());
  }
};

// Equality operator for ResourceId
inline bool operator==(const ResourceId& lhs, const ResourceId& rhs) {
  return lhs.table_name == rhs.table_name &&
         lhs.column_name == rhs.column_name &&
         lhs.row_group_id == rhs.row_group_id &&
         lhs.element_id == rhs.element_id;
}

// Lock manager interface
class ARROW_EXPORT LockManager {
public:
  virtual ~LockManager() = default;

  static Result<std::shared_ptr<LockManager>> Make();

  // Acquire a lock on a resource
  virtual Status AcquireLock(const ResourceId& resource, TransactionId transaction_id, LockType type) = 0;
  virtual Status AcquireLock(const std::string& table_name, TransactionId transaction_id, LockType type) = 0;

  // Release a lock on a resource
  virtual Status ReleaseLock(const ResourceId& resource, TransactionId transaction_id) = 0;
  virtual Status ReleaseLock(const std::string& table_name, TransactionId transaction_id) = 0;

  // Upgrade a lock from one type to another
  virtual Status UpgradeLock(const ResourceId& resource, TransactionId transaction_id, LockType new_type) = 0;
  virtual Status UpgradeLock(const std::string& table_name, TransactionId transaction_id, LockType new_type) = 0;

  // Check if a transaction holds a lock on a resource
  virtual bool HasLock(const ResourceId& resource, TransactionId transaction_id, LockType type) const = 0;
  virtual bool HasLock(const std::string& table_name, TransactionId transaction_id, LockType type) const = 0;

  // Check if a lock request would be compatible with existing locks
  virtual bool IsCompatible(const ResourceId& resource, LockType type) const = 0;
  virtual bool IsCompatible(const std::string& table_name, LockType type) const = 0;

  // Get all locks held by a transaction
  virtual std::vector<std::pair<ResourceId, LockType>> GetLocks(TransactionId transaction_id) const = 0;

protected:
  LockManager() = default;
};

// Concrete lock manager implementation
class ARROW_EXPORT LockManagerImpl : public LockManager {
public:
  LockManagerImpl();

  Status AcquireLock(const ResourceId& resource, TransactionId transaction_id, LockType type) override;
  Status AcquireLock(const std::string& table_name, TransactionId transaction_id, LockType type) override;

  Status ReleaseLock(const ResourceId& resource, TransactionId transaction_id) override;
  Status ReleaseLock(const std::string& table_name, TransactionId transaction_id) override;

  Status UpgradeLock(const ResourceId& resource, TransactionId transaction_id, LockType new_type) override;
  Status UpgradeLock(const std::string& table_name, TransactionId transaction_id, LockType new_type) override;

  bool HasLock(const ResourceId& resource, TransactionId transaction_id, LockType type) const override;
  bool HasLock(const std::string& table_name, TransactionId transaction_id, LockType type) const override;

  bool IsCompatible(const ResourceId& resource, LockType type) const override;
  bool IsCompatible(const std::string& table_name, LockType type) const override;

  std::vector<std::pair<ResourceId, LockType>> GetLocks(TransactionId transaction_id) const override;

private:
  // Helper methods
  ResourceId TableResource(const std::string& table_name) const;
  bool IsLockCompatible(LockType existing, LockType requested) const;
  Status AcquireLockInternal(const ResourceId& resource, TransactionId transaction_id, LockType type);
  Status ReleaseLockInternal(const ResourceId& resource, TransactionId transaction_id);
  Status UpgradeLockInternal(const ResourceId& resource, TransactionId transaction_id, LockType new_type);
  void UpdateLockInfo(LockInfo* lock_info);

  mutable std::mutex mutex_;
  std::unordered_map<ResourceId, LockInfo, ResourceIdHash> locks_;
  std::unordered_map<TransactionId, std::set<ResourceId>> transaction_locks_;
};

}  // namespace transaction
}  // namespace arrow