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
#include <mutex>

#include "arrow/status.h"
#include "gandiva/expression.h"
#include "gandiva/configuration.h"
#include "gandiva/dynamic_rule_manager.h"
#include "gandiva/multi_rule_optimizer.h"
#include "gandiva/projector.h"
#include "gandiva/filter.h"

namespace gandiva {

/// \brief A stream processor that supports dynamic loading and updating of rules
class GANDIVA_EXPORT DynamicRuleStreamProcessor {
public:
  /// \brief Create a new DynamicRuleStreamProcessor
  /// \param schema The schema of the input data
  /// \param config The configuration for the processor
  /// \param processor The created processor
  /// \return Status indicating success or failure
  static Status Make(const arrow::SchemaPtr& schema,
                     const std::shared_ptr<Configuration>& config,
                     std::shared_ptr<DynamicRuleStreamProcessor>* processor);

  ~DynamicRuleStreamProcessor();

  /// \brief Load a new rule
  /// \param rule The rule to load
  /// \return Status indicating success or failure
  Status LoadRule(const RulePtr& rule);

  /// \brief Update an existing rule
  /// \param rule The updated rule
  /// \return Status indicating success or failure
  Status UpdateRule(const RulePtr& rule);

  /// \brief Unload a rule
  /// \param rule_id The id of the rule to unload
  /// \return Status indicating success or failure
  Status UnloadRule(const std::string& rule_id);

  /// \brief Process a batch of data
  /// \param batch The input data batch
  /// \param output A vector to hold the output arrays
  /// \return Status indicating success or failure
  Status ProcessBatch(const arrow::RecordBatch& batch,
                      arrow::ArrayVector* output);

  /// \brief Get the current number of loaded rules
  /// \return The number of loaded rules
  int GetRuleCount() const;

  /// \brief Get all currently loaded rules
  /// \return A vector of all loaded rules
  RuleVector GetAllRules() const;

private:
  DynamicRuleStreamProcessor(const arrow::SchemaPtr& schema,
                            const std::shared_ptr<Configuration>& config);

  /// \brief Initialize the processor
  Status Init();

  /// \brief Recompile the projector with the current set of rules
  Status Recompile();

  /// \brief Swap the current projector with the new one
  /// \param new_projector The new projector to use
  void SwapProjector(std::shared_ptr<Projector> new_projector);

  arrow::SchemaPtr schema_;
  std::shared_ptr<Configuration> config_;
  std::unique_ptr<DynamicRuleManager> rule_manager_;
  std::unique_ptr<MultiRuleOptimizer> optimizer_;
  std::shared_ptr<Projector> current_projector_;
  mutable std::mutex mutex_;
  bool is_compiled_;
};

}  // namespace gandiva
