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

#include "arrow/transaction/lock_manager.h"
#include "arrow/util/mutex.h"
#include "arrow/util/checked_cast.h"

namespace arrow {
namespace transaction {

// LockManagerImpl implementation

LockManagerImpl::LockManagerImpl() {
}

Result<std::shared_ptr<LockManager>> LockManager::Make() {
  return std::make_shared<LockManagerImpl>();
}

ResourceId LockManagerImpl::TableResource(const std::string& table_name) const {
  return ResourceId{table_name, "", -1, -1};
}

bool LockManagerImpl::IsLockCompatible(LockType existing, LockType requested) const {
  return kLockCompatibility[existing][requested];
}

Status LockManagerImpl::AcquireLock(const ResourceId& resource, TransactionId transaction_id, LockType type) {
  return AcquireLockInternal(resource, transaction_id, type);
}

Status LockManagerImpl::AcquireLock(const std::string& table_name, TransactionId transaction_id, LockType type) {
  ResourceId resource = TableResource(table_name);
  return AcquireLockInternal(resource, transaction_id, type);
}

Status LockManagerImpl::AcquireLockInternal(const ResourceId& resource, TransactionId transaction_id, LockType type) {
  std::lock_guard<std::mutex> lock(mutex_);

  // Check if transaction already holds the lock or a stronger lock
  if (HasLock(resource, transaction_id, type)) {
    return Status::OK();
  }

  // Check compatibility with existing locks
  if (!IsCompatible(resource, type)) {
    // For now, we'll just return a busy status
    // In a real implementation, we would handle waiting and deadlock detection
    return Status::Busy("Resource is locked by another transaction");
  }

  // Get or create lock info for the resource
  auto& lock_info = locks_[resource];

  // Add the lock request
  lock_info.requests.push_back({transaction_id, type, true});

  // Update lock counters
  UpdateLockInfo(&lock_info);

  // Track the lock for the transaction
  transaction_locks_[transaction_id].insert(resource);

  return Status::OK();
}

Status LockManagerImpl::ReleaseLock(const ResourceId& resource, TransactionId transaction_id) {
  return ReleaseLockInternal(resource, transaction_id);
}

Status LockManagerImpl::ReleaseLock(const std::string& table_name, TransactionId transaction_id) {
  ResourceId resource = TableResource(table_name);
  return ReleaseLockInternal(resource, transaction_id);
}

Status LockManagerImpl::ReleaseLockInternal(const ResourceId& resource, TransactionId transaction_id) {
  std::lock_guard<std::mutex> lock(mutex_);

  // Find the lock info for the resource
  auto lock_it = locks_.find(resource);
  if (lock_it == locks_.end()) {
    return Status::Invalid("No lock found for resource: " + resource.ToString());
  }

  LockInfo& lock_info = lock_it->second;

  // Find the lock request for this transaction
  auto request_it = std::find_if(lock_info.requests.begin(), lock_info.requests.end(),
      [transaction_id](const LockRequest& req) {
        return req.transaction_id == transaction_id;
      });

  if (request_it == lock_info.requests.end()) {
    return Status::Invalid("Transaction does not hold lock for resource: " + resource.ToString());
  }

  // Remove the lock request
  lock_info.requests.erase(request_it);

  // Update lock counters
  UpdateLockInfo(&lock_info);

  // Remove the resource from the transaction's lock set
  auto transaction_it = transaction_locks_.find(transaction_id);
  if (transaction_it != transaction_locks_.end()) {
    transaction_it->second.erase(resource);
    if (transaction_it->second.empty()) {
      transaction_locks_.erase(transaction_it);
    }
  }

  // Remove the lock info if there are no more requests
  if (lock_info.requests.empty()) {
    locks_.erase(lock_it);
  }

  return Status::OK();
}

Status LockManagerImpl::UpgradeLock(const ResourceId& resource, TransactionId transaction_id, LockType new_type) {
  return UpgradeLockInternal(resource, transaction_id, new_type);
}

Status LockManagerImpl::UpgradeLock(const std::string& table_name, TransactionId transaction_id, LockType new_type) {
  ResourceId resource = TableResource(table_name);
  return UpgradeLockInternal(resource, transaction_id, new_type);
}

Status LockManagerImpl::UpgradeLockInternal(const ResourceId& resource, TransactionId transaction_id, LockType new_type) {
  std::lock_guard<std::mutex> lock(mutex_);

  // Find the lock info for the resource
  auto lock_it = locks_.find(resource);
  if (lock_it == locks_.end()) {
    return Status::Invalid("No lock found for resource: " + resource.ToString());
  }

  LockInfo& lock_info = lock_it->second;

  // Find the lock request for this transaction
  auto request_it = std::find_if(lock_info.requests.begin(), lock_info.requests.end(),
      [transaction_id](const LockRequest& req) {
        return req.transaction_id == transaction_id;
      });

  if (request_it == lock_info.requests.end()) {
    return Status::Invalid("Transaction does not hold lock for resource: " + resource.ToString());
  }

  LockType old_type = request_it->type;

  // Check if we're already at the requested lock type or higher
  if (old_type == new_type ||
      (old_type == kExclusiveLock) ||
      (new_type == kSharedLock && (old_type == kIntentExclusive || old_type == kExclusiveLock)) ||
      (new_type == kIntentShared && (old_type == kIntentExclusive || old_type == kExclusiveLock))) {
    return Status::OK();
  }

  // Check if upgrading is possible (no conflicting locks)
  for (const auto& req : lock_info.requests) {
    if (req.transaction_id != transaction_id && !IsLockCompatible(req.type, new_type)) {
      return Status::Busy("Cannot upgrade lock: resource is locked by another transaction");
    }
  }

  // Update the lock type
  request_it->type = new_type;

  // Update lock counters
  UpdateLockInfo(&lock_info);

  return Status::OK();
}

bool LockManagerImpl::HasLock(const ResourceId& resource, TransactionId transaction_id, LockType type) const {
  std::lock_guard<std::mutex> lock(mutex_);

  auto lock_it = locks_.find(resource);
  if (lock_it == locks_.end()) {
    return false;
  }

  const LockInfo& lock_info = lock_it->second;

  for (const auto& req : lock_info.requests) {
    if (req.transaction_id == transaction_id && req.granted) {
      // Check if the held lock is the same or stronger than requested
      if (req.type == type ||
          (req.type == kExclusiveLock) ||
          (type == kSharedLock && (req.type == kIntentExclusive || req.type == kExclusiveLock)) ||
          (type == kIntentShared && (req.type == kIntentExclusive || req.type == kExclusiveLock))) {
        return true;
      }
    }
  }

  return false;
}

bool LockManagerImpl::HasLock(const std::string& table_name, TransactionId transaction_id, LockType type) const {
  ResourceId resource = TableResource(table_name);
  return HasLock(resource, transaction_id, type);
}

bool LockManagerImpl::IsCompatible(const ResourceId& resource, LockType type) const {
  std::lock_guard<std::mutex> lock(mutex_);

  auto lock_it = locks_.find(resource);
  if (lock_it == locks_.end()) {
    return true;
  }

  const LockInfo& lock_info = lock_it->second;

  // Check compatibility with existing locks
  for (const auto& req : lock_info.requests) {
    if (!IsLockCompatible(req.type, type)) {
      return false;
    }
  }

  return true;
}

bool LockManagerImpl::IsCompatible(const std::string& table_name, LockType type) const {
  ResourceId resource = TableResource(table_name);
  return IsCompatible(resource, type);
}

std::vector<std::pair<ResourceId, LockType>> LockManagerImpl::GetLocks(TransactionId transaction_id) const {
  std::lock_guard<std::mutex> lock(mutex_);

  std::vector<std::pair<ResourceId, LockType>> result;

  auto transaction_it = transaction_locks_.find(transaction_id);
  if (transaction_it == transaction_locks_.end()) {
    return result;
  }

  for (const auto& resource : transaction_it->second) {
    auto lock_it = locks_.find(resource);
    if (lock_it != locks_.end()) {
      for (const auto& req : lock_it->second.requests) {
        if (req.transaction_id == transaction_id && req.granted) {
          result.emplace_back(resource, req.type);
          break;
        }
      }
    }
  }

  return result;
}

void LockManagerImpl::UpdateLockInfo(LockInfo* lock_info) {
  lock_info->shared_count = 0;
  lock_info->has_exclusive = false;
  lock_info->has_intent_shared = false;
  lock_info->has_intent_exclusive = false;

  for (const auto& req : lock_info->requests) {
    if (req.granted) {
      switch (req.type) {
        case kSharedLock:
          lock_info->shared_count++;
          break;
        case kExclusiveLock:
          lock_info->has_exclusive = true;
          break;
        case kIntentShared:
          lock_info->has_intent_shared = true;
          break;
        case kIntentExclusive:
          lock_info->has_intent_exclusive = true;
          break;
      }
    }
  }
}

}  // namespace transaction
}  // namespace arrow