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

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "arrow/status.h"
#include "gandiva/expression.h"
#include "gandiva/configuration.h"

namespace gandiva {

/// \brief A rule represents a single expression with a unique identifier
class GANDIVA_EXPORT Rule {
public:
  Rule(const std::string& id, const ExpressionPtr& expression)
      : id_(id), expression_(expression) {}

  const std::string& id() const { return id_; }
  const ExpressionPtr& expression() const { return expression_; }

private:
  std::string id_;
  ExpressionPtr expression_;
};

using RulePtr = std::shared_ptr<Rule>;
using RuleVector = std::vector<RulePtr>;

/// \brief Manages dynamic loading, updating, and unloading of rules
class GANDIVA_EXPORT DynamicRuleManager {
public:
  explicit DynamicRuleManager(const std::shared_ptr<Configuration>& config)
      : config_(config) {}

  /// \brief Load a new rule
  /// \param rule The rule to load
  /// \return Status indicating success or failure
  Status LoadRule(const RulePtr& rule);

  /// \brief Update an existing rule
  /// \param rule The updated rule (must have the same id as an existing rule)
  /// \return Status indicating success or failure
  Status UpdateRule(const RulePtr& rule);

  /// \brief Unload a rule
  /// \param rule_id The id of the rule to unload
  /// \return Status indicating success or failure
  Status UnloadRule(const std::string& rule_id);

  /// \brief Get all currently loaded rules
  /// \return A vector of all loaded rules
  RuleVector GetAllRules() const;

  /// \brief Get a specific rule by id
  /// \param rule_id The id of the rule to get
  /// \return The rule if found, nullptr otherwise
  RulePtr GetRuleById(const std::string& rule_id) const;

  /// \brief Check if a rule exists
  /// \param rule_id The id of the rule to check
  /// \return True if the rule exists, false otherwise
  bool HasRule(const std::string& rule_id) const;

  /// \brief Clear all rules
  void ClearAllRules();

private:
  std::shared_ptr<Configuration> config_;
  std::unordered_map<std::string, RulePtr> rules_;
};

}  // namespace gandiva
