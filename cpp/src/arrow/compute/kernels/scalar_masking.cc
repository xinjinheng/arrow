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

#include "arrow/compute/kernels/scalar_string_internal.h"
#include "arrow/compute/registry.h"
#include "arrow/compute/function.h"
#include "arrow/compute/kernel.h"
#include "arrow/compute/function_options.h"
#include "arrow/compute/kernels/scalar_masking.h"
#include "arrow/util/bit_util.h"

#include <algorithm>
#include <string>
#include <vector>

namespace arrow {
namespace compute {

// PartialMaskOptions implementation
constexpr const char PartialMaskOptions::kTypeName[];

PartialMaskOptions::PartialMaskOptions() : PartialMaskOptions(3, 4, '*') {}

PartialMaskOptions::PartialMaskOptions(int32_t prefix_length, int32_t suffix_length, char mask_char)
    : FunctionOptions(nullptr), prefix_length(prefix_length), suffix_length(suffix_length), mask_char(mask_char) {}

PartialMaskOptions PartialMaskOptions::Defaults() {
  return PartialMaskOptions();
}

// ReplaceMaskOptions implementation
constexpr const char ReplaceMaskOptions::kTypeName[];

ReplaceMaskOptions::ReplaceMaskOptions() : ReplaceMaskOptions("***") {}

ReplaceMaskOptions::ReplaceMaskOptions(std::string replacement)
    : FunctionOptions(nullptr), replacement(std::move(replacement)) {}

ReplaceMaskOptions ReplaceMaskOptions::Defaults() {
  return ReplaceMaskOptions();
}

namespace internal {

// Get the FunctionOptionsType for PartialMaskOptions
static auto kPartialMaskOptionsType = GetFunctionOptionsType<PartialMaskOptions>(
    DataMember("prefix_length", &PartialMaskOptions::prefix_length),
    DataMember("suffix_length", &PartialMaskOptions::suffix_length),
    DataMember("mask_char", &PartialMaskOptions::mask_char));

// Get the FunctionOptionsType for ReplaceMaskOptions  
static auto kReplaceMaskOptionsType = GetFunctionOptionsType<ReplaceMaskOptions>(
    DataMember("replacement", &ReplaceMaskOptions::replacement));

// Initialize options types
static Status RegisterMaskingOptionsTypes(FunctionRegistry* registry) {
  ARROW_RETURN_NOT_OK(registry->AddFunctionOptionsType(kPartialMaskOptionsType));
  ARROW_RETURN_NOT_OK(registry->AddFunctionOptionsType(kReplaceMaskOptionsType));
  return Status::OK();
}

// 部分掩码脱敏内核：保留前n位和后m位，中间用*填充
template <typename ArrayType>
class PartialMaskKernel : public ScalarKernel {
 public:
  PartialMaskKernel() : ScalarKernel({ArrayType::type_id}, /*out_type=*/OutputType::SameAsInput(), /*exec=*/NULLPTR, /*init=*/&Init) {
    this->can_write_into_slices = false;
  }

  // 内核状态：保存配置参数
  struct State {
    int32_t prefix_len;
    int32_t suffix_len;
    char mask_char;
  };

  // 内核初始化函数，从FunctionOptions中获取参数
  static Result<std::unique_ptr<KernelState>> Init(KernelContext* ctx, const KernelInitArgs& args) {
    auto state = std::make_unique<State>();
    
    // 设置默认值
    state->prefix_len = 3;
    state->suffix_len = 4;
    state->mask_char = '*';
    
    // 从FunctionOptions获取参数
    if (args.options != nullptr) {
      const auto& options = static_cast<const PartialMaskOptions&>(*args.options);
      state->prefix_len = options.prefix_length;
      state->suffix_len = options.suffix_length;
      state->mask_char = options.mask_char;
    }
    
    return std::unique_ptr<KernelState>(std::move(state));
  }

  // 内核执行函数
  Status Call(KernelContext* ctx, const ExecBatch& batch, Datum* out) const override {
    const ArrayType& input = *batch[0].array();
    
    // 获取内核状态
    const auto& state = *static_cast<const State*>(ctx->kernel_state());
    int32_t prefix_len = state.prefix_len;
    int32_t suffix_len = state.suffix_len;
    char mask_char = state.mask_char;
    
    auto out_builder = MakeBuilder(ctx->memory_pool(), input.type());
    ARROW_ASSIGN_OR_RAISE(auto builder, out_builder);

    int64_t length = input.length;
    auto status = builder->Resize(length);
    if (!status.ok()) return status;

    typename ArrayType::Builder* str_builder = static_cast<typename ArrayType::Builder*>(builder.get());

    for (int64_t i = 0; i < length; ++i) {
      if (input.IsNull(i)) {
        ARROW_RETURN_NOT_OK(str_builder->AppendNull());
        continue;
      }
      util::string_view value = input.GetView(i);
      int64_t value_len = value.size();
      
      if (value_len <= prefix_len + suffix_len) {
        // 值长度不足，全部掩码
        std::string masked(value_len, mask_char);
        ARROW_RETURN_NOT_OK(str_builder->Append(masked));
      } else {
        std::string masked;
        masked.reserve(value_len);
        masked.append(value.substr(0, prefix_len));
        masked.append(value_len - prefix_len - suffix_len, mask_char);
        masked.append(value.substr(value_len - suffix_len));
        ARROW_RETURN_NOT_OK(str_builder->Append(masked));
      }
    }

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Array> result, builder->Finish());
    *out = Datum(std::move(result));
    return Status::OK();
  }
};

// 替换脱敏内核：将敏感信息替换为固定字符串
template <typename ArrayType>
class ReplaceMaskKernel : public ScalarKernel {
 public:
  ReplaceMaskKernel() : ScalarKernel({ArrayType::type_id}, /*out_type=*/OutputType::SameAsInput(), /*exec=*/NULLPTR, /*init=*/&Init) {
    this->can_write_into_slices = false;
  }

  // 内核状态：保存配置参数
  struct State {
    std::string replacement;
  };

  // 内核初始化函数，从FunctionOptions中获取参数
  static Result<std::unique_ptr<KernelState>> Init(KernelContext* ctx, const KernelInitArgs& args) {
    auto state = std::make_unique<State>();
    
    // 设置默认值
    state->replacement = "***";
    
    // 从FunctionOptions获取参数
    if (args.options != nullptr) {
      const auto& options = static_cast<const ReplaceMaskOptions&>(*args.options);
      state->replacement = options.replacement;
    }
    
    return std::unique_ptr<KernelState>(std::move(state));
  }

  // 内核执行函数
  Status Call(KernelContext* ctx, const ExecBatch& batch, Datum* out) const override {
    const ArrayType& input = *batch[0].array();
    
    // 获取内核状态
    const auto& state = *static_cast<const State*>(ctx->kernel_state());
    const std::string& replacement = state.replacement;
    
    auto out_builder = MakeBuilder(ctx->memory_pool(), input.type());
    ARROW_ASSIGN_OR_RAISE(auto builder, out_builder);

    int64_t length = input.length;
    auto status = builder->Resize(length);
    if (!status.ok()) return status;

    typename ArrayType::Builder* str_builder = static_cast<typename ArrayType::Builder*>(builder.get());

    for (int64_t i = 0; i < length; ++i) {
      if (input.IsNull(i)) {
        ARROW_RETURN_NOT_OK(str_builder->AppendNull());
      } else {
        ARROW_RETURN_NOT_OK(str_builder->Append(replacement));
      }
    }

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Array> result, builder->Finish());
    *out = Datum(std::move(result));
    return Status::OK();
  }
};

// 哈希脱敏内核：将敏感信息转换为哈希值
template <typename ArrayType>
class HashMaskKernel : public ScalarKernel {
 public:
  HashMaskKernel() : ScalarKernel({ArrayType::type_id}) {}

  Status Call(KernelContext* ctx, const ExecBatch& batch, Datum* out) const override {
    const ArrayType& input = *batch[0].array();
    auto out_builder = MakeBuilder(ctx->memory_pool(), input.type());
    ARROW_ASSIGN_OR_RAISE(auto builder, out_builder);

    int64_t length = input.length;
    auto status = builder->Resize(length);
    if (!status.ok()) return status;

    typename ArrayType::Builder* str_builder = static_cast<typename ArrayType::Builder*>(builder.get());

    for (int64_t i = 0; i < length; ++i) {
      if (input.IsNull(i)) {
        ARROW_RETURN_NOT_OK(str_builder->AppendNull());
      } else {
        util::string_view value = input.GetView(i);
        // 使用简单的哈希函数，实际应用中应使用更安全的哈希算法
        uint64_t hash = 0;
        for (char c : value) {
          hash = hash * 31 + static_cast<unsigned char>(c);
        }
        std::string hash_str = std::to_string(hash);
        ARROW_RETURN_NOT_OK(str_builder->Append(hash_str));
      }
    }

    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Array> result, builder->Finish());
    *out = Datum(std::move(result));
    return Status::OK();
  }
};

}  // namespace internal

// 注册脱敏函数
Status RegisterMaskingFunctions(FunctionRegistry* registry) {
  // 部分掩码函数
  FunctionDoc partial_mask_doc("Partially mask sensitive information", 
                            "", 
                            {"value"}, 
                            "PartialMaskOptions");
  auto partial_mask_func = std::make_shared<ScalarFunction>(
      "partial_mask", Arity::Unary(), partial_mask_doc, /*executor=*/nullptr);
  // 设置函数选项类型
  partial_mask_func->SetDefaultOptions(std::make_shared<PartialMaskOptions>());
  
  // 注册String类型的部分掩码内核
  ARROW_RETURN_NOT_OK(partial_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::STRING)}, OutputType(Type::STRING)),
      std::make_unique<internal::PartialMaskKernel<StringArray>>()));
  
  // 注册LargeString类型的部分掩码内核
  ARROW_RETURN_NOT_OK(partial_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::LARGE_STRING)}, OutputType(Type::LARGE_STRING)),
      std::make_unique<internal::PartialMaskKernel<LargeStringArray>>()));
  
  // 替换掩码函数
  FunctionDoc replace_mask_doc("Replace sensitive information with fixed string", 
                            "", 
                            {"value"}, 
                            "ReplaceMaskOptions");
  auto replace_mask_func = std::make_shared<ScalarFunction>(
      "replace_mask", Arity::Unary(), replace_mask_doc, /*executor=*/nullptr);
  // 设置函数选项类型
  replace_mask_func->SetDefaultOptions(std::make_shared<ReplaceMaskOptions>());
  
  // 注册String类型的替换掩码内核
  ARROW_RETURN_NOT_OK(replace_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::STRING)}, OutputType(Type::STRING)),
      std::make_unique<internal::ReplaceMaskKernel<StringArray>>()));
  
  // 注册LargeString类型的替换掩码内核
  ARROW_RETURN_NOT_OK(replace_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::LARGE_STRING)}, OutputType(Type::LARGE_STRING)),
      std::make_unique<internal::ReplaceMaskKernel<LargeStringArray>>()));
  
  // 哈希掩码函数
  FunctionDoc hash_mask_doc("Mask sensitive information by hashing", 
                          "", 
                          {"value"});
  auto hash_mask_func = std::make_shared<ScalarFunction>(
      "hash_mask", Arity::Unary(), hash_mask_doc, /*executor=*/nullptr);
  
  // 注册String类型的哈希掩码内核
  ARROW_RETURN_NOT_OK(hash_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::STRING)}, OutputType(Type::STRING)),
      std::make_unique<internal::HashMaskKernel<StringArray>>()));
  
  // 注册LargeString类型的哈希掩码内核
  ARROW_RETURN_NOT_OK(hash_mask_func->AddKernel(
      KernelSignature::Make({InputType(Type::LARGE_STRING)}, OutputType(Type::LARGE_STRING)),
      std::make_unique<internal::HashMaskKernel<LargeStringArray>>()));
  
  // 将函数注册到注册表
  ARROW_RETURN_NOT_OK(registry->AddFunction(std::move(partial_mask_func)));
  ARROW_RETURN_NOT_OK(registry->AddFunction(std::move(replace_mask_func)));
  ARROW_RETURN_NOT_OK(registry->AddFunction(std::move(hash_mask_func)));
  
  // 注册选项类型
  ARROW_RETURN_NOT_OK(internal::RegisterMaskingOptionsTypes(registry));
  
  return Status::OK();
}

}  // namespace compute
}  // namespace arrow