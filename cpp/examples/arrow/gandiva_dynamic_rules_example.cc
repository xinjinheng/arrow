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

#include <iostream>
#include <memory>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/array.h"
#include "arrow/buffer.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"

#include "gandiva/dynamic_rule_stream_processor.h"
#include "gandiva/expression.h"
#include "gandiva/tree_expr_builder.h"
#include "gandiva/configuration.h"

using namespace arrow;
using namespace gandiva;
using namespace std;

// Create a sample schema
SchemaPtr CreateSchema() {
  vector<FieldPtr> fields = {
    field("id", int32()),
    field("name", utf8()),
    field("age", int32()),
    field("salary", float64()),
    field("department", utf8())
  };
  
  return schema(fields);
}

// Create a sample record batch
RecordBatchPtr CreateSampleBatch(const SchemaPtr& schema) {
  // Create sample data
  auto id_array = ArrayFromJSON(int32(), "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10]");
  auto name_array = ArrayFromJSON(utf8(), 
    "['Alice', 'Bob', 'Charlie', 'David', 'Eve', 'Frank', 'Grace', 'Heidi', 'Ivan', 'Judy']");
  auto age_array = ArrayFromJSON(int32(), "[25, 32, 47, 19, 35, 52, 28, 41, 30, 27]");
  auto salary_array = ArrayFromJSON(float64(), 
    "[50000, 60000, 75000, 40000, 65000, 80000, 55000, 70000, 62000, 58000]");
  auto department_array = ArrayFromJSON(utf8(), 
    "['Engineering', 'Marketing', 'Engineering', 'Sales', 'Marketing', 'Engineering', 'Sales', 'Engineering', 'Marketing', 'Sales']");
  
  return RecordBatch::Make(schema, 10, 
    {id_array, name_array, age_array, salary_array, department_array});
}

// Create example rules
vector<RulePtr> CreateExampleRules() {
  vector<RulePtr> rules;
  
  // Rule 1: Calculate annual salary (salary * 12)
  { 
    auto salary_field = field("salary", float64());
    auto salary_node = TreeExprBuilder::MakeField(salary_field);
    auto twelve_literal = TreeExprBuilder::MakeLiteral(12.0, float64());
    auto multiply_node = TreeExprBuilder::MakeFunction("multiply", 
      {salary_node, twelve_literal}, float64());
    auto expr = make_shared<Expression>(multiply_node, 
      field("annual_salary", float64()));
    rules.push_back(make_shared<Rule>("annual_salary", expr));
  }
  
  // Rule 2: Check if age is greater than 30
  { 
    auto age_field = field("age", int32());
    auto age_node = TreeExprBuilder::MakeField(age_field);
    auto thirty_literal = TreeExprBuilder::MakeLiteral(30, int32());
    auto greater_node = TreeExprBuilder::MakeFunction("greater_than", 
      {age_node, thirty_literal}, boolean());
    auto expr = make_shared<Expression>(greater_node, 
      field("age_over_30", boolean()));
    rules.push_back(make_shared<Rule>("age_over_30", expr));
  }
  
  // Rule 3: Check if department is 'Engineering'
  { 
    auto dept_field = field("department", utf8());
    auto dept_node = TreeExprBuilder::MakeField(dept_field);
    auto eng_literal = TreeExprBuilder::MakeLiteral("Engineering", utf8());
    auto equal_node = TreeExprBuilder::MakeFunction("equal", 
      {dept_node, eng_literal}, boolean());
    auto expr = make_shared<Expression>(equal_node, 
      field("is_engineering", boolean()));
    rules.push_back(make_shared<Rule>("is_engineering", expr));
  }
  
  return rules;
}

// Create an updated rule for annual salary with bonus
RulePtr CreateUpdatedAnnualSalaryRule() {
  // Updated rule: Calculate annual salary with 10% bonus (salary * 12 * 1.1)
  auto salary_field = field("salary", float64());
  auto salary_node = TreeExprBuilder::MakeField(salary_field);
  auto twelve_literal = TreeExprBuilder::MakeLiteral(12.0, float64());
  auto multiply1_node = TreeExprBuilder::MakeFunction("multiply", 
    {salary_node, twelve_literal}, float64());
  auto bonus_literal = TreeExprBuilder::MakeLiteral(1.1, float64());
  auto multiply2_node = TreeExprBuilder::MakeFunction("multiply", 
    {multiply1_node, bonus_literal}, float64());
  auto expr = make_shared<Expression>(multiply2_node, 
    field("annual_salary_with_bonus", float64()));
  return make_shared<Rule>("annual_salary", expr);
}

// Create a new rule for salary category
RulePtr CreateSalaryCategoryRule() {
  // Rule: Categorize salary into low, medium, or high
  auto salary_field = field("salary", float64());
  auto salary_node = TreeExprBuilder::MakeField(salary_field);
  
  // Low: salary < 50000
  auto low_threshold = TreeExprBuilder::MakeLiteral(50000.0, float64());
  auto low_condition = TreeExprBuilder::MakeFunction("less_than", 
    {salary_node, low_threshold}, boolean());
  auto low_result = TreeExprBuilder::MakeLiteral("low", utf8());
  
  // Medium: 50000 <= salary < 70000
  auto medium_threshold1 = TreeExprBuilder::MakeLiteral(50000.0, float64());
  auto medium_condition1 = TreeExprBuilder::MakeFunction("greater_than_or_equal_to", 
    {salary_node, medium_threshold1}, boolean());
  auto medium_threshold2 = TreeExprBuilder::MakeLiteral(70000.0, float64());
  auto medium_condition2 = TreeExprBuilder::MakeFunction("less_than", 
    {salary_node, medium_threshold2}, boolean());
  auto medium_condition = TreeExprBuilder::MakeFunction("and", 
    {medium_condition1, medium_condition2}, boolean());
  auto medium_result = TreeExprBuilder::MakeLiteral("medium", utf8());
  
  // High: salary >= 70000
  auto high_threshold = TreeExprBuilder::MakeLiteral(70000.0, float64());
  auto high_condition = TreeExprBuilder::MakeFunction("greater_than_or_equal_to", 
    {salary_node, high_threshold}, boolean());
  auto high_result = TreeExprBuilder::MakeLiteral("high", utf8());
  
  // Combine with if-else
  auto if1_node = TreeExprBuilder::MakeFunction("if", 
    {low_condition, low_result, medium_result}, utf8());
  auto if2_node = TreeExprBuilder::MakeFunction("if", 
    {high_condition, high_result, if1_node}, utf8());
  
  auto expr = make_shared<Expression>(if2_node, 
    field("salary_category", utf8()));
  return make_shared<Rule>("salary_category", expr);
}

int main() {
  // Create schema
  auto schema = CreateSchema();
  cout << "Schema created successfully." << endl;
  
  // Create configuration
  auto config = ConfigurationBuilder::DefaultConfiguration();
  
  // Create dynamic rule stream processor
  shared_ptr<DynamicRuleStreamProcessor> processor;
  auto status = DynamicRuleStreamProcessor::Make(schema, config, &processor);
  if (!status.ok()) {
    cerr << "Failed to create processor: " << status.message() << endl;
    return 1;
  }
  cout << "Dynamic rule stream processor created successfully." << endl;
  
  // Create example rules
  auto rules = CreateExampleRules();
  cout << "Created " << rules.size() << " example rules." << endl;
  
  // Load all rules
  for (const auto& rule : rules) {
    status = processor->LoadRule(rule);
    if (!status.ok()) {
      cerr << "Failed to load rule " << rule->id() << ": " << status.message() << endl;
      return 1;
    }
    cout << "Loaded rule: " << rule->id() << endl;
  }
  
  // Create sample data batch
  auto batch = CreateSampleBatch(schema);
  cout << "Created sample batch with " << batch->num_rows() << " rows." << endl;
  
  // Process the batch
  ArrayVector output;
  status = processor->ProcessBatch(*batch, &output);
  if (!status.ok()) {
    cerr << "Failed to process batch: " << status.message() << endl;
    return 1;
  }
  cout << "Processed batch successfully. Output arrays: " << output.size() << endl;
  
  // Print the output
  cout << "\nOutput results:" << endl;
  for (int i = 0; i < output.size(); ++i) {
    cout << "\nOutput " << i << " (" << processor->GetAllRules()[i]->id() << "):" << endl;
    cout << output[i]->ToString() << endl;
  }
  
  // Update the annual salary rule
  cout << "\nUpdating rule: annual_salary" << endl;
  auto updated_rule = CreateUpdatedAnnualSalaryRule();
  status = processor->UpdateRule(updated_rule);
  if (!status.ok()) {
    cerr << "Failed to update rule: " << status.message() << endl;
    return 1;
  }
  cout << "Updated rule successfully." << endl;
  
  // Add a new rule for salary category
  cout << "\nAdding new rule: salary_category" << endl;
  auto new_rule = CreateSalaryCategoryRule();
  status = processor->LoadRule(new_rule);
  if (!status.ok()) {
    cerr << "Failed to add new rule: " << status.message() << endl;
    return 1;
  }
  cout << "Added new rule successfully." << endl;
  
  // Process another batch
  cout << "\nProcessing another batch with updated rules..." << endl;
  output.clear();
  status = processor->ProcessBatch(*batch, &output);
  if (!status.ok()) {
    cerr << "Failed to process batch: " << status.message() << endl;
    return 1;
  }
  cout << "Processed batch successfully. Output arrays: " << output.size() << endl;
  
  // Print the updated output
  cout << "\nUpdated output results:" << endl;
  for (int i = 0; i < output.size(); ++i) {
    cout << "\nOutput " << i << " (" << processor->GetAllRules()[i]->id() << "):" << endl;
    cout << output[i]->ToString() << endl;
  }
  
  // Unload a rule
  cout << "\nUnloading rule: age_over_30" << endl;
  status = processor->UnloadRule("age_over_30");
  if (!status.ok()) {
    cerr << "Failed to unload rule: " << status.message() << endl;
    return 1;
  }
  cout << "Unloaded rule successfully." << endl;
  
  // Process a final batch
  cout << "\nProcessing final batch with remaining rules..." << endl;
  output.clear();
  status = processor->ProcessBatch(*batch, &output);
  if (!status.ok()) {
    cerr << "Failed to process batch: " << status.message() << endl;
    return 1;
  }
  cout << "Processed batch successfully. Output arrays: " << output.size() << endl;
  
  // Print the final output
  cout << "\nFinal output results:" << endl;
  for (int i = 0; i < output.size(); ++i) {
    cout << "\nOutput " << i << " (" << processor->GetAllRules()[i]->id() << "):" << endl;
    cout << output[i]->ToString() << endl;
  }
  
  cout << "\nAll operations completed successfully!" << endl;
  return 0;
}
