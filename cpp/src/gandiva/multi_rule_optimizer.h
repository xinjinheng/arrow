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
#include "gandiva/dynamic_rule_manager.h"

namespace gandiva {

class ExpressionAnalyzer;
class ExpressionRewriter;
class CommonSubexpressionFinder;
class InstructionReorderer;

/// \brief Optimizes multiple rules to improve performance
class GANDIVA_EXPORT MultiRuleOptimizer {
public:
  explicit MultiRuleOptimizer(const std::shared_ptr<Configuration>& config);
  ~MultiRuleOptimizer();

  /// \brief Optimize a set of rules
  /// \param rules The rules to optimize
  /// \param optimized_expressions The resulting optimized expressions
  /// \return Status indicating success or failure
  Status Optimize(const RuleVector& rules, ExpressionVector* optimized_expressions);

  /// \brief Get statistics about the optimizations applied
  /// \return A map of optimization names to the number of times they were applied
  const std::unordered_map<std::string, int>& optimization_stats() const {
    return optimization_stats_;
  }

private:
  /// \brief Analyze the expressions to gather information for optimization
  Status AnalyzeExpressions(const ExpressionVector& expressions);

  /// \brief Rewrite expressions to eliminate redundancy and improve alignment
  Status RewriteExpressions(ExpressionVector* expressions);

  /// \brief Reorder instructions to improve cache performance
  Status ReorderInstructions(ExpressionVector* expressions);

  /// \brief Optimize based on data distribution information
  Status OptimizeForDataDistribution(ExpressionVector* expressions);

  std::shared_ptr<Configuration> config_;
  std::unique_ptr<ExpressionAnalyzer> analyzer_;
  std::unique_ptr<ExpressionRewriter> rewriter_;
  std::unique_ptr<CommonSubexpressionFinder> cse_finder_;
  std::unique_ptr<InstructionReorderer> reorderer_;
  std::unordered_map<std::string, int> optimization_stats_;
};

/// \brief Analyzes expressions to gather information for optimization
class GANDIVA_EXPORT ExpressionAnalyzer {
public:
  explicit ExpressionAnalyzer(const std::shared_ptr<Configuration>& config)
      : config_(config) {}

  /// \brief Analyze a vector of expressions
  /// \param expressions The expressions to analyze
  /// \return Status indicating success or failure
  Status Analyze(const ExpressionVector& expressions);

  /// \brief Get the dependencies of an expression
  /// \param expr The expression to get dependencies for
  /// \return A vector of field names that the expression depends on
  std::vector<std::string> GetDependencies(const ExpressionPtr& expr) const;

private:
  std::shared_ptr<Configuration> config_;
  std::unordered_map<ExpressionPtr, std::vector<std::string>> dependencies_;
};

/// \brief Rewrites expressions to eliminate redundancy and improve alignment
class GANDIVA_EXPORT ExpressionRewriter {
public:
  explicit ExpressionRewriter(const std::shared_ptr<Configuration>& config)
      : config_(config) {}

  /// \brief Rewrite a vector of expressions
  /// \param expressions The expressions to rewrite
  /// \return Status indicating success or failure
  Status Rewrite(ExpressionVector* expressions);

private:
  std::shared_ptr<Configuration> config_;
};

/// \brief Finds common subexpressions across multiple rules
class GANDIVA_EXPORT CommonSubexpressionFinder {
public:
  explicit CommonSubexpressionFinder(const std::shared_ptr<Configuration>& config)
      : config_(config) {}

  /// \brief Find common subexpressions in a vector of expressions
  /// \param expressions The expressions to analyze
  /// \param common_subexpressions A map of common subexpressions to their usage count
  /// \return Status indicating success or failure
  Status Find(const ExpressionVector& expressions,
              std::unordered_map<ExpressionPtr, int>* common_subexpressions);

private:
  std::shared_ptr<Configuration> config_;
};

/// \brief Reorders instructions to improve cache performance
class GANDIVA_EXPORT InstructionReorderer {
public:
  explicit InstructionReorderer(const std::shared_ptr<Configuration>& config)
      : config_(config) {}

  /// \brief Reorder instructions in a vector of expressions
  /// \param expressions The expressions to reorder
  /// \return Status indicating success or failure
  Status Reorder(ExpressionVector* expressions);

private:
  std::shared_ptr<Configuration> config_;
};

}  // namespace gandiva
