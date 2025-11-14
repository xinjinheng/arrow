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

#include "arrow/compute/function.h"
#include "arrow/compute/function_options.h"

namespace arrow {
namespace compute {

class ARROW_EXPORT PartialMaskOptions : public FunctionOptions {
 public:
  /// rief Create PartialMaskOptions with specified parameters.
  ///
  /// \param prefix_length The number of characters to keep at the beginning
  /// \param suffix_length The number of characters to keep at the end
  /// \param mask_char The character to use for masking
  explicit PartialMaskOptions(int32_t prefix_length = 3, int32_t suffix_length = 4, char mask_char = '*');
  PartialMaskOptions();
  
  static constexpr const char kTypeName[] = "PartialMaskOptions";
  
  /// rief The number of characters to keep at the beginning of the string.
  int32_t prefix_length;
  /// rief The number of characters to keep at the end of the string.
  int32_t suffix_length;
  /// rief The character to use for masking the middle part of the string.
  char mask_char;
  
  /// rief Create a PartialMaskOptions with default values.
  static PartialMaskOptions Defaults();
};

class ARROW_EXPORT ReplaceMaskOptions : public FunctionOptions {
 public:
  /// rief Create ReplaceMaskOptions with specified replacement string.
  ///
  /// \param replacement The string to use for masking
  explicit ReplaceMaskOptions(std::string replacement = "***");
  ReplaceMaskOptions();
  
  static constexpr const char kTypeName[] = "ReplaceMaskOptions";
  
  /// rief The string to use for masking.
  std::string replacement;
  
  /// rief Create a ReplaceMaskOptions with default values.
  static ReplaceMaskOptions Defaults();
};

/// rief Register masking functions for data desensitization
///
/// This includes functions for partial masking, replacement masking, and hash masking
ARROW_EXPORT Status RegisterMaskingFunctions(FunctionRegistry* registry);

}  // namespace compute
}  // namespace arrow