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

#include "gandiva/multi_rule_optimizer.h"

#include <algorithm>
#include <functional>
#include <unordered_set>

#include "arrow/status.h"
#include "gandiva/expression.h"
#include "gandiva/node.h"
#include "gandiva/tree_expr_builder.h"

namespace gandiva {

MultiRuleOptimizer::MultiRuleOptimizer(const std::shared_ptr<Configuration>& config)
    : config_(config),
      analyzer_(std::make_unique<ExpressionAnalyzer>(config)),
      rewriter_(std::make_unique<ExpressionRewriter>(config)),
      cse_finder_(std::make_unique<CommonSubexpressionFinder>(config)),
      reorderer_(std::make_unique<InstructionReorderer>(config)) {
  optimization_stats_.emplace("common_subexpressions_removed", 0);
  optimization_stats_.emplace("constants_folded", 0);
  optimization_stats_.emplace("instructions_reordered", 0);
}

MultiRuleOptimizer::~MultiRuleOptimizer() = default;

Status MultiRuleOptimizer::Optimize(const RuleVector& rules, ExpressionVector* optimized_expressions) {
  if (rules.empty()) {
    return Status::Invalid("No rules to optimize");
  }
  
  // Extract expressions from rules
  ExpressionVector expressions;
  expressions.reserve(rules.size());
  for (const auto& rule : rules) {
    expressions.push_back(rule->expression());
  }
  
  // Analyze expressions
  ARROW_RETURN_NOT_OK(AnalyzeExpressions(expressions));
  
  // Rewrite expressions to eliminate redundancy
  ARROW_RETURN_NOT_OK(RewriteExpressions(&expressions));
  
  // Reorder instructions to improve cache performance
  ARROW_RETURN_NOT_OK(ReorderInstructions(&expressions));
  
  // Optimize based on data distribution
  ARROW_RETURN_NOT_OK(OptimizeForDataDistribution(&expressions));
  
  // Output the optimized expressions
  *optimized_expressions = std::move(expressions);
  return Status::OK();
}

Status MultiRuleOptimizer::AnalyzeExpressions(const ExpressionVector& expressions) {
  return analyzer_->Analyze(expressions);
}

Status MultiRuleOptimizer::RewriteExpressions(ExpressionVector* expressions) {
  return rewriter_->Rewrite(expressions);
}

Status MultiRuleOptimizer::ReorderInstructions(ExpressionVector* expressions) {
  return reorderer_->Reorder(expressions);
}

Status MultiRuleOptimizer::OptimizeForDataDistribution(ExpressionVector* expressions) {
  // This is a placeholder for future optimization based on data distribution
  // For now, we'll just return OK
  return Status::OK();
}

// ExpressionAnalyzer implementation
Status ExpressionAnalyzer::Analyze(const ExpressionVector& expressions) {
  dependencies_.clear();
  
  for (const auto& expr : expressions) {
    std::vector<std::string> deps;
    
    // Recursively find all field references in the expression
    std::function<void(NodePtr)> find_dependencies = [&](NodePtr node) {
      if (node->node_type() == Node::kField) {
        auto field_node = std::static_pointer_cast<FieldNode>(node);
        deps.push_back(field_node->field()->name());
      } else {
        for (const auto& child : node->children()) {
          find_dependencies(child);
        }
      }
    };
    
    find_dependencies(expr->root());
    
    // Remove duplicates
    std::sort(deps.begin(), deps.end());
    deps.erase(std::unique(deps.begin(), deps.end()), deps.end());
    
    dependencies_[expr] = std::move(deps);
  }
  
  return Status::OK();
}

std::vector<std::string> ExpressionAnalyzer::GetDependencies(const ExpressionPtr& expr) const {
  auto it = dependencies_.find(expr);
  return it != dependencies_.end() ? it->second : std::vector<std::string>();
}

// ExpressionRewriter implementation
Status ExpressionRewriter::Rewrite(ExpressionVector* expressions) {
  for (auto& expr : *expressions) {
    // Recursively rewrite the expression tree
    std::function<NodePtr(NodePtr)> rewrite_node = [&](NodePtr node) {
      // First rewrite all children
      std::vector<NodePtr> rewritten_children;
      rewritten_children.reserve(node->children().size());
      for (const auto& child : node->children()) {
        rewritten_children.push_back(rewrite_node(child));
      }
      
      // Apply rewrite rules to this node
      NodePtr rewritten_node = node;
      
      // Constant folding for addition
      if (node->node_type() == Node::kFunction && 
          node->name() == "add" && 
          rewritten_children.size() == 2) {
        auto left = rewritten_children[0];
        auto right = rewritten_children[1];
        
        if (left->node_type() == Node::kLiteral && 
            right->node_type() == Node::kLiteral) {
          auto left_literal = std::static_pointer_cast<LiteralNode>(left);
          auto right_literal = std::static_pointer_cast<LiteralNode>(right);
          
          // Only handle int32 for now
          if (left_literal->type()->id() == arrow::int32() && 
              right_literal->type()->id() == arrow::int32()) {
            int32_t left_value = left_literal->GetValue<int32_t>();
            int32_t right_value = right_literal->GetValue<int32_t>();
            int32_t result = left_value + right_value;
            
            rewritten_node = TreeExprBuilder::MakeLiteral(result, arrow::int32());
          }
        }
      }
      
      // Return the rewritten node (with rewritten children)
      if (rewritten_node == node) {
        // No change to this node, but children may have changed
        return TreeExprBuilder::MakeFunction(node->name(), rewritten_children, node->return_type());
      } else {
        // This node was rewritten
        return rewritten_node;
      }
    };
    
    NodePtr rewritten_root = rewrite_node(expr->root());
    expr = std::make_shared<Expression>(rewritten_root, expr->result());
  }
  
  return Status::OK();
}

// CommonSubexpressionFinder implementation
Status CommonSubexpressionFinder::Find(const ExpressionVector& expressions,
                                       std::unordered_map<ExpressionPtr, int>* common_subexpressions) {
  common_subexpressions->clear();
  
  // Simple implementation: hash expressions and count occurrences
  std::unordered_map<std::string, std::vector<ExpressionPtr>> expr_hashes;
  
  for (const auto& expr : expressions) {
    std::string expr_str = expr->ToString();
    expr_hashes[expr_str].push_back(expr);
  }
  
  // Find expressions that occur more than once
  for (const auto& pair : expr_hashes) {
    if (pair.second.size() > 1) {
      (*common_subexpressions)[pair.second[0]] = pair.second.size();
    }
  }
  
  return Status::OK();
}

// InstructionReorderer implementation
Status InstructionReorderer::Reorder(ExpressionVector* expressions) {
  // Simple implementation: sort expressions by their dependencies to improve cache locality
  std::sort(expressions->begin(), expressions->end(), [](const ExpressionPtr& a, const ExpressionPtr& b) {
    return a->ToString() < b->ToString();
  });
  
  return Status::OK();
}

}  // namespace gandiva
