# IncrementalCompression 分布式状态同步方案

## 1. 现有架构分析

### 1.1 IncrementalCompressionState 结构
```cpp
struct ARROW_EXPORT IncrementalCompressionState {
  std::shared_ptr<Array> dictionary;  // 字典压缩的字典
  std::unordered_map<std::string, int64_t> frequency_map;  // 重复模式的频率统计
  std::shared_ptr<void> compression_context;  // 压缩上下文（如LZ4/ZSTD）
  std::shared_ptr<void> decompression_context;  // 解压上下文
};```

### 1.2 IncrementalCompressor 接口
```cpp
class ARROW_EXPORT IncrementalCompressor {
  // ...
  virtual std::shared_ptr<IncrementalCompressionState> GetState() const = 0;
  virtual Status SetState(const std::shared_ptr<IncrementalCompressionState>& state) = 0;
  // ...
};```

### 1.3 现有问题
- `IncrementalCompressionState` 包含字典和频率统计等跨批次共享信息
- 当 `enable_cross_batch_compression=true` 时，需要在多节点间同步这些状态
- 节点故障可能导致状态不一致

## 2. 分布式状态同步设计

### 2.1 状态同步架构

#### 2.1.1 架构选择
- **集中式状态存储**：使用一个中心节点或分布式存储系统（如ZooKeeper、etcd、HDFS）存储全局状态
- **状态版本控制**：每个状态都有版本号，确保状态更新的顺序性
- **状态传播机制**：节点定期从中心存储拉取最新状态，或中心存储推送状态更新

#### 2.1.2 架构图
```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Node A         │     │  Node B         │     │  Node C         │
├─────────────────┤     ├─────────────────┤     ├─────────────────┤
│  Incremental    │     │  Incremental    │     │  Incremental    │
│  Compressor     │     │  Compressor     │     │  Compressor     │
└─────────────────┘     └─────────────────┘     └─────────────────┘
          │                       │                       │
          ▼                       ▼                       ▼
┌─────────────────────────────────────────────────────────────────┐
│                     集中式状态存储系统                          │
│                     （ZooKeeper/etcd/HDFS）                      │
└─────────────────────────────────────────────────────────────────┘
```

### 2.2 状态同步协议

#### 2.2.1 状态序列化
- 实现 `IncrementalCompressionState` 的序列化和反序列化
- 使用Arrow的IPC格式序列化字典
- 使用JSON或Protocol Buffers序列化频率统计
- 压缩上下文需要根据具体压缩算法实现序列化（如ZSTD的`ZSTD_CCtx_parameter_encode`和`ZSTD_CCtx_parameter_decode`）

#### 2.2.2 状态更新流程
```
1. 节点A完成一批次的压缩，生成新的状态S1
2. 节点A将S1序列化并发送到中心存储
3. 中心存储为S1分配版本号V1，并存储
4. 其他节点定期从中心存储拉取最新版本的状态
5. 节点B获取到S1，反序列化并更新本地状态
```

#### 2.2.3 状态一致性保证
- **版本号机制**：每个状态更新都有唯一的版本号，确保状态的顺序性
- **乐观锁**：在更新状态时检查版本号，避免并发冲突
- **状态回滚**：如果节点更新状态失败，可以回滚到之前的版本

### 2.3 节点故障处理

#### 2.3.1 故障检测
- 使用心跳机制检测节点故障
- 中心存储定期检查节点的心跳状态

#### 2.3.2 状态恢复
- 当节点故障恢复后，从中心存储拉取最新的状态
- 如果中心存储的状态版本比本地版本新，则更新本地状态
- 如果本地状态有未提交的更新，则丢弃并使用中心存储的最新状态

#### 2.3.3 状态冗余
- 在多个节点或存储系统中复制状态，确保状态的可用性
- 使用副本一致性协议（如Raft、Paxos）保证副本之间的一致性

### 2.4 性能优化

#### 2.4.1 增量状态更新
- 只同步状态的变化部分，而不是整个状态
- 例如，只同步新添加的字典项或频率统计的增量

#### 2.4.2 批量状态更新
- 将多个状态更新批量发送到中心存储，减少网络开销
- 设置批量更新的时间间隔或大小阈值

#### 2.4.3 本地缓存
- 节点本地缓存最近的状态，减少对中心存储的访问
- 缓存定期刷新或在状态更新时失效

### 2.5 实现要点

#### 2.5.1 状态序列化接口
```cpp
class ARROW_EXPORT IncrementalCompressionStateSerializer {
 public:
  // 序列化状态到Buffer
  static Result<std::shared_ptr<Buffer>> Serialize(const IncrementalCompressionState& state);
  // 从Buffer反序列化状态
  static Result<IncrementalCompressionState> Deserialize(const std::shared_ptr<Buffer>& buffer);
};
```

#### 2.5.2 分布式状态管理器
```cpp
class ARROW_EXPORT DistributedCompressionStateManager {
 public:
  // 初始化状态管理器
  static Result<std::shared_ptr<DistributedCompressionStateManager>> Make(
      const std::string& storage_url, const IncrementalCompressionOptions& options);
  
  // 获取最新状态
  Result<std::shared_ptr<IncrementalCompressionState>> GetLatestState();
  
  // 更新状态
  Status UpdateState(const std::shared_ptr<IncrementalCompressionState>& state);
  
  // 注册状态变化监听器
  Status RegisterListener(std::function<void(const std::shared_ptr<IncrementalCompressionState>&)> listener);
};
```

#### 2.5.3 集成到IncrementalCompressor
```cpp
class ARROW_EXPORT DistributedIncrementalCompressor : public IncrementalCompressor {
 public:
  DistributedIncrementalCompressor(
      std::unique_ptr<IncrementalCompressor> base_compressor,
      std::shared_ptr<DistributedCompressionStateManager> state_manager);
  
  // ... 实现IncrementalCompressor的接口 ...
  
  // 覆盖GetState和SetState方法
  std::shared_ptr<IncrementalCompressionState> GetState() const override;
  Status SetState(const std::shared_ptr<IncrementalCompressionState>& state) override;
  
 private:
  std::unique_ptr<IncrementalCompressor> base_compressor_;
  std::shared_ptr<DistributedCompressionStateManager> state_manager_;
  std::shared_ptr<IncrementalCompressionState> local_state_;
};
```

## 3. 测试方案

### 3.1 单元测试
- 测试状态序列化和反序列化
- 测试状态版本控制
- 测试状态增量更新

### 3.2 集成测试
- 测试多节点状态同步
- 测试节点故障恢复
- 测试高并发状态更新

### 3.3 性能测试
- 测试状态同步的延迟
- 测试状态同步的吞吐量
- 测试大规模状态的同步性能

## 4. 总结

该方案通过集中式状态存储、版本控制和状态传播机制，解决了分布式场景下IncrementalCompressionState的同步问题。同时，通过故障检测、状态恢复和状态冗余等机制，保证了节点故障时的状态一致性。性能优化措施可以减少状态同步的开销，提高系统的整体性能。