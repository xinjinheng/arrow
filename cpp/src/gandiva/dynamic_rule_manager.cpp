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

#include "gandiva/dynamic_rule_manager.h"

#include "arrow/status.h"
#include "gandiva/expression.h"

namespace gandiva {

Status DynamicRuleManager::LoadRule(const RulePtr& rule) {
  if (rule == nullptr) {
    return Status::Invalid("Rule cannot be null");
  }
  
  const std::string& rule_id = rule->id();
  if (rules_.find(rule_id) != rules_.end()) {
    return Status::Invalid("Rule with id '" + rule_id + "' already exists");
  }
  
  rules_[rule_id] = rule;
  return Status::OK();
}

Status DynamicRuleManager::UpdateRule(const RulePtr& rule) {
  if (rule == nullptr) {
    return Status::Invalid("Rule cannot be null");
  }
  
  const std::string& rule_id = rule->id();
  if (rules_.find(rule_id) == rules_.end()) {
    return Status::KeyError("Rule with id '" + rule_id + "' not found");
  }
  
  rules_[rule_id] = rule;
  return Status::OK();
}

Status DynamicRuleManager::UnloadRule(const std::string& rule_id) {
  auto it = rules_.find(rule_id);
  if (it == rules_.end()) {
    return Status::KeyError("Rule with id '" + rule_id + "' not found");
  }
  
  rules_.erase(it);
  return Status::OK();
}

RuleVector DynamicRuleManager::GetAllRules() const {
  RuleVector result;
  result.reserve(rules_.size());
  for (const auto& pair : rules_) {
    result.push_back(pair.second);
  }
  return result;
}

RulePtr DynamicRuleManager::GetRuleById(const std::string& rule_id) const {
  auto it = rules_.find(rule_id);
  return it != rules_.end() ? it->second : nullptr;
}

bool DynamicRuleManager::HasRule(const std::string& rule_id) const {
  return rules_.find(rule_id) != rules_.end();
}

void DynamicRuleManager::ClearAllRules() {
  rules_.clear();
}

}  // namespace gandiva
