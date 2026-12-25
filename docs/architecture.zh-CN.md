# 架构总览

[English](architecture.md) | 简体中文

`shard` 将集群成员管理与分片再均衡（控制面）同 Pod 间实体消息通信（数据面）彻底解耦。

## 核心组件

- **ShardManager（`pkg/manager`）**：
  - 按 `Role` 维护独立的 Pod 成员表与 `1..NumberOfShards` 分片分配表。
  - 启动时从 `Storage` 恢复 Pod 与分配状态，并通过 `PodsHealth` 过滤已失效节点。
  - 在 Pod 注册、注销或到达 `RebalanceInterval` 周期时执行再均衡。
  - 保证单写者语义：先探测相关 Pod 存活，**先调用 `UnassignShards`**（排空并停止旧 Pod 上的实体），仅对卸载成功的分片再调用 `AssignShards`。
  - 保护滚动升级：当集群存在多个 `ServerVersion` 时，暂停常规再均衡并优先将未分配分片调度到最高版本的 Pod。

- **Sharding（`pkg/shard`）**：
  - 启动时通过 `ShardManagerClient.GetAssignments` 拉取初始分片表（对并发的 `HandleAssign` / `HandleUnassign` 做 CAS 保护），并通过 `Storage.WatchAssignments` 持续监听变更。
  - 基于 `ShardID(entityID, NumberOfShards)` 计算目标分片并直接路由到归属 Pod。默认使用 `FNV1aShardID`，也提供兼容 JVM 的 `JavaStringShardID`。
  - 通过每个类型独立的 `entityManager` 托管 `EntityTypeKey` 与 `TopicTypeKey` 实例，支持串行/并发邮箱、`MailboxCapacity` 限制、`LoadEntity` 准入控制、`ConcurrentMessage` / `UninterruptibleMessage` 特性、`EntityInterceptor` 拦截器与空闲钝化回收。
  - 在持有 `1` 号分片且未处于关闭状态的 Pod 上托管集群单例。

- **传输层（`pkg/grpc`）**：
  - 通过 gRPC 暴露 `ShardingService`（`ShardingServer`）与 `ShardManagerService`（`ManagerServer`），内置 Server Reflection 与标准 gRPC 健康检查。
  - `ShardingServer` 会校验 `AssignShards` 与 `UnassignShards` 请求中的 `role` 是否与当前 Pod 的 `Role` 一致，不匹配时返回 `codes.FailedPrecondition`。
  - `GrpcPods` 按 Pod 复用连接池，并将 `Unavailable` / `Canceled` 等传输错误转换为 `PodUnavailableError` 或 `ErrStreamCancelled`，便于调用方自动上报异常节点并透明重试。

## 数据面高可用

Pod 之间的业务流量直接使用 `Sharding` 内缓存的分片路由表与 `GrpcPods` 直连通道。即使 `ShardManager` 发生重启或短暂不可用，已分配分片上的消息路由与实体处理仍可不中断地继续运行。
