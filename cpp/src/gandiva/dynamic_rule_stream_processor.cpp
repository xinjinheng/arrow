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

#include "gandiva/dynamic_rule_stream_processor.h"

#include <chrono>
#include <thread>

#include "arrow/status.h"
#include "gandiva/expression.h"
#include "gandiva/projector.h"
#include "gandiva/filter.h"

namespace gandiva {

DynamicRuleStreamProcessor::DynamicRuleStreamProcessor(const arrow::SchemaPtr& schema,
                                                       const std::shared_ptr<Configuration>& config)
    : schema_(schema),
      config_(config),
      rule_manager_(std::make_unique<DynamicRuleManager>(config)),
      optimizer_(std::make_unique<MultiRuleOptimizer>(config)),
      is_compiled_(false) {
}

DynamicRuleStreamProcessor::~DynamicRuleStreamProcessor() = default;

Status DynamicRuleStreamProcessor::Make(const arrow::SchemaPtr& schema,
                                        const std::shared_ptr<Configuration>& config,
                                        std::shared_ptr<DynamicRuleStreamProcessor>* processor) {
  if (schema == nullptr) {
    return Status::Invalid("Schema cannot be null");
  }
  
  if (config == nullptr) {
    return Status::Invalid("Configuration cannot be null");
  }
  
  auto ptr = std::shared_ptr<DynamicRuleStreamProcessor>(
      new DynamicRuleStreamProcessor(schema, config));
  
  ARROW_RETURN_NOT_OK(ptr->Init());
  
  *processor = ptr;
  return Status::OK();
}

Status DynamicRuleStreamProcessor::Init() {
  // Initialize with no rules
  is_compiled_ = false;
  return Status::OK();
}

Status DynamicRuleStreamProcessor::LoadRule(const RulePtr& rule) {
  if (rule == nullptr) {
    return Status::Invalid("Rule cannot be null");
  }
  
  std::lock_guard<std::mutex> lock(mutex_);
  
  // Load the rule
  ARROW_RETURN_NOT_OK(rule_manager_->LoadRule(rule));
  
  // Recompile the projector
  ARROW_RETURN_NOT_OK(Recompile());
  
  return Status::OK();
}

Status DynamicRuleStreamProcessor::UpdateRule(const RulePtr& rule) {
  if (rule == nullptr) {
    return Status::Invalid("Rule cannot be null");
  }
  
  std::lock_guard<std::mutex> lock(mutex_);
  
  // Update the rule
  ARROW_RETURN_NOT_OK(rule_manager_->UpdateRule(rule));
  
  // Recompile the projector
  ARROW_RETURN_NOT_OK(Recompile());
  
  return Status::OK();
}

Status DynamicRuleStreamProcessor::UnloadRule(const std::string& rule_id) {
  std::lock_guard<std::mutex> lock(mutex_);
  
  // Unload the rule
  ARROW_RETURN_NOT_OK(rule_manager_->UnloadRule(rule_id));
  
  // Recompile the projector
  ARROW_RETURN_NOT_OK(Recompile());
  
  return Status::OK();
}

Status DynamicRuleStreamProcessor::ProcessBatch(const arrow::RecordBatch& batch,
                                               arrow::ArrayVector* output) {
  if (batch.schema() != schema_) {
    return Status::Invalid("Batch schema does not match processor schema");
  }
  
  std::shared_ptr<Projector> projector;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!is_compiled_) {
      return Status::Invalid("No rules loaded");
    }
    projector = current_projector_;
  }
  
  // Process the batch using the current projector
  return projector->Evaluate(batch, arrow::default_memory_pool(), output);
}

int DynamicRuleStreamProcessor::GetRuleCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return rule_manager_->GetAllRules().size();
}

RuleVector DynamicRuleStreamProcessor::GetAllRules() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return rule_manager_->GetAllRules();
}

Status DynamicRuleStreamProcessor::Recompile() {
  auto start_time = std::chrono::high_resolution_clock::now();
  
  // Get all currently loaded rules
  RuleVector rules = rule_manager_->GetAllRules();
  
  if (rules.empty()) {
    // No rules, set is_compiled_ to false
    is_compiled_ = false;
    current_projector_.reset();
    return Status::OK();
  }
  
  // Optimize the rules
  ExpressionVector optimized_expressions;
  ARROW_RETURN_NOT_OK(optimizer_->Optimize(rules, &optimized_expressions));
  
  // Create a new projector with the optimized expressions
  std::shared_ptr<Projector> new_projector;
  ARROW_RETURN_NOT_OK(Projector::Make(schema_, optimized_expressions, config_, &new_projector));
  
  // Swap the current projector with the new one
  SwapProjector(new_projector);
  
  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time).count();
  
  // Check if the recompile time exceeds 100ms (as per requirement)
  if (duration > 100) {
    return Status::Invalid("Rule update took too long: " + std::to_string(duration) + "ms");
  }
  
  return Status::OK();
}

void DynamicRuleStreamProcessor::SwapProjector(std::shared_ptr<Projector> new_projector) {
  current_projector_ = std::move(new_projector);
  is_compiled_ = true;
}

}  // namespace gandiva
