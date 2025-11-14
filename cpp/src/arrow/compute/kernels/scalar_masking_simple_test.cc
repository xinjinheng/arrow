// 简单的测试程序来验证ScalarMasking参数配置功能
// 这个测试不需要完整的CMake构建系统

#include <iostream>
#include <string>
#include <vector>

#include "arrow/compute/kernels/scalar_masking.h"

using namespace arrow;
using namespace arrow::compute;
using namespace arrow::internal;

// 简单的StringArray构造函数
std::shared_ptr<StringArray> MakeStringArray(const std::vector<std::string>& values) {
  std::vector<std::shared_ptr<Buffer>> buffers(3);
  
  // 计算数据大小
  int64_t total_size = 0;
  for (const auto& str : values) {
    total_size += str.size();
  }
  
  // 创建值缓冲区
  auto data_buffer = AllocateBuffer(total_size).ValueOrDie();
  std::memcpy(data_buffer->mutable_data(), values[0].data(), values[0].size());
  int64_t offset = values[0].size();
  for (size_t i = 1; i < values.size(); ++i) {
    std::memcpy(data_buffer->mutable_data() + offset, values[i].data(), values[i].size());
    offset += values[i].size();
  }
  buffers[1] = data_buffer;
  
  // 创建偏移量缓冲区
  auto offsets_buffer = AllocateBuffer(sizeof(int32_t) * (values.size() + 1)).ValueOrDie();
  int32_t* offsets = reinterpret_cast<int32_t*>(offsets_buffer->mutable_data());
  offsets[0] = 0;
  for (size_t i = 1; i <= values.size(); ++i) {
    offsets[i] = offsets[i-1] + static_cast<int32_t>(values[i-1].size());
  }
  buffers[0] = offsets_buffer;
  
  // 创建空值缓冲区（没有空值）
  buffers[2] = nullptr;
  
  // 创建StringArray
  return std::make_shared<StringArray>(std::make_shared<StringType>(), static_cast<int64_t>(values.size()), std::move(buffers), 0, 0);
}

// 测试部分掩码功能
void TestPartialMask() {
  std::cout << "Testing PartialMask..." << std::endl;
  
  // 创建测试数据
  std::vector<std::string> values = {"13812345678", "110101199001011234", "test@example.com"};
  std::shared_ptr<StringArray> input = MakeStringArray(values);
  
  // 创建内核
  internal::PartialMaskKernel<StringArray> kernel;
  
  // 创建内核上下文
  KernelContext ctx(nullptr, nullptr, nullptr, nullptr);
  
  // 创建默认选项
  PartialMaskOptions options;
  
  // 创建内核初始化参数
  KernelInitArgs init_args;
  init_args.options = &options;
  
  // 初始化内核
  auto state = kernel.Init(&ctx, init_args).ValueOrDie();
  ctx.set_kernel_state(std::move(state));
  
  // 创建执行批处理
  ExecBatch batch({Datum(input)});
  
  // 执行内核
  Datum result;
  Status status = kernel.Call(&ctx, batch, &result);
  
  if (!status.ok()) {
    std::cerr << "Error: " << status.ToString() << std::endl;
    return;
  }
  
  // 输出结果
  std::shared_ptr<StringArray> result_array = result.make_array().cast<StringArray>();
  for (int64_t i = 0; i < result_array->length(); ++i) {
    std::cout << "  Input: " << values[i] << std::endl;
    std::cout << "  Output: " << result_array->GetString(i) << std::endl;
  }
  
  std::cout << "PartialMask test completed." << std::endl;
}

// 测试替换掩码功能
void TestReplaceMask() {
  std::cout << "\nTesting ReplaceMask..." << std::endl;
  
  // 创建测试数据
  std::vector<std::string> values = {"password123", "secret456", "confidential"};
  std::shared_ptr<StringArray> input = MakeStringArray(values);
  
  // 创建内核
  internal::ReplaceMaskKernel<StringArray> kernel;
  
  // 创建内核上下文
  KernelContext ctx(nullptr, nullptr, nullptr, nullptr);
  
  // 创建默认选项
  ReplaceMaskOptions options;
  
  // 创建内核初始化参数
  KernelInitArgs init_args;
  init_args.options = &options;
  
  // 初始化内核
  auto state = kernel.Init(&ctx, init_args).ValueOrDie();
  ctx.set_kernel_state(std::move(state));
  
  // 创建执行批处理
  ExecBatch batch({Datum(input)});
  
  // 执行内核
  Datum result;
  Status status = kernel.Call(&ctx, batch, &result);
  
  if (!status.ok()) {
    std::cerr << "Error: " << status.ToString() << std::endl;
    return;
  }
  
  // 输出结果
  std::shared_ptr<StringArray> result_array = result.make_array().cast<StringArray>();
  for (int64_t i = 0; i < result_array->length(); ++i) {
    std::cout << "  Input: " << values[i] << std::endl;
    std::cout << "  Output: " << result_array->GetString(i) << std::endl;
  }
  
  std::cout << "ReplaceMask test completed." << std::endl;
}

// 测试自定义参数的部分掩码功能
void TestPartialMaskCustomParams() {
  std::cout << "\nTesting PartialMask with custom params..." << std::endl;
  
  // 创建测试数据
  std::vector<std::string> values = {"13812345678", "110101199001011234"};
  std::shared_ptr<StringArray> input = MakeStringArray(values);
  
  // 创建内核
  internal::PartialMaskKernel<StringArray> kernel;
  
  // 创建内核上下文
  KernelContext ctx(nullptr, nullptr, nullptr, nullptr);
  
  // 创建自定义选项
  PartialMaskOptions options;
  options.prefix_length = 2;
  options.suffix_length = 2;
  options.mask_char = 'x';
  
  // 创建内核初始化参数
  KernelInitArgs init_args;
  init_args.options = &options;
  
  // 初始化内核
  auto state = kernel.Init(&ctx, init_args).ValueOrDie();
  ctx.set_kernel_state(std::move(state));
  
  // 创建执行批处理
  ExecBatch batch({Datum(input)});
  
  // 执行内核
  Datum result;
  Status status = kernel.Call(&ctx, batch, &result);
  
  if (!status.ok()) {
    std::cerr << "Error: " << status.ToString() << std::endl;
    return;
  }
  
  // 输出结果
  std::shared_ptr<StringArray> result_array = result.make_array().cast<StringArray>();
  for (int64_t i = 0; i < result_array->length(); ++i) {
    std::cout << "  Input: " << values[i] << std::endl;
    std::cout << "  Output: " << result_array->GetString(i) << std::endl;
  }
  
  std::cout << "PartialMask custom params test completed." << std::endl;
}

int main() {
  std::cout << "Testing ScalarMasking parameter configuration..." << std::endl;
  
  TestPartialMask();
  TestReplaceMask();
  TestPartialMaskCustomParams();
  
  std::cout << "\nAll tests completed." << std::endl;
  return 0;
}