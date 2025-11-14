# CMakeLists.txt for incremental compression distributed framework

# 添加分布式增量压缩的源文件
add_library(arrow_incremental_compression_distributed
  ../incremental_compression_distributed.cc
  ../incremental_compression_distributed_fs.cc
)

target_link_libraries(arrow_incremental_compression_distributed
  PRIVATE
    arrow
    arrow_ipc
    nlohmann_json::nlohmann_json
)

# 添加测试程序
add_executable(incremental_compression_distributed_test
  ../incremental_compression_distributed_test.cc
)

target_link_libraries(incremental_compression_distributed_test
  PRIVATE
    arrow
    arrow_incremental_compression_distributed
    arrow_util
    gtest
    gtest_main
)

# 添加示例程序
add_executable(incremental_compression_distributed_example
  ../incremental_compression_distributed_example.cc
)

target_link_libraries(incremental_compression_distributed_example
  PRIVATE
    arrow
    arrow_incremental_compression_distributed
    arrow_util
)

# 启用测试
enable_testing()
add_test(NAME incremental_compression_distributed_test
  COMMAND incremental_compression_distributed_test
)
