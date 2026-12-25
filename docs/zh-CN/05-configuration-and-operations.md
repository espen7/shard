# 05. 配置与运维部署

[English](../en/05-configuration-and-operations.md) | 简体中文

[← 广播主题、集群单例与拦截器](04-topics-singletons-interceptors.md) · [文档中心](../README.zh-CN.md) · [下一章：再均衡、滚动升级与排障 →](06-rebalancing-and-troubleshooting.md)

本章整理 `shard` 的全部配置项、可插拔后端默认值、独立 `shard-manager` 命令行参数以及生产部署与优雅退出最佳实践。

## Pod 配置（`shard.Config`）

使用 `shard.DefaultConfig()` 获取默认配置：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `Role` | `shard.DefaultRole`（`"default"`） | 逻辑 Pod 分组与隔离边界标识。 |
| `NumberOfShards` | `300` | 每个 Role 的分片总数（`1..NumberOfShards`），同一 Role 内必须保持一致。 |
| `SelfHost` | `"localhost"` | 对外通告的主机名或 Pod IP，供其他 Pod 访问。 |
| `ShardingPort` | `54321` | `ShardingServer` 监听的 gRPC 端口。 |
| `ShardManagerHost` | `"localhost"` | Shard Manager 地址。 |
| `ShardManagerPort` | `8080` | Shard Manager gRPC 端口。 |
| `ServerVersion` | `"1.0.0"` | 滚动升级期间用于版本感知分配的版本号。 |
| `PassivateIdleEntityAfter` | `1m` | 实体空闲多久后触发钝化回收。 |
| `EntityTerminationTimeout` | `3s` | 停止实体时排空并执行 `cleanup` 的宽限时间。 |
| `AskTimeout` | `10s` | `Ask` / `TellAck` 默认超时（设为 `shard.NoAskTimeout` 可禁用）。 |
| `UnregisterRetryInterval` | `3s` | 优雅注销重试间隔。 |
| `UnregisterRetryCount` | `5` | 优雅注销最大重试次数。 |
| `GlobalInterceptor` | 零值 | 可选的 Pod 级全局 `EntityInterceptor[any]`。 |
| `Metrics` | `NoopShardingMetrics` | 可选的 `ShardingMetrics` 实现。 |
| `Logger` | `slog.Default()` | 结构化日志器。 |

## Manager 配置（`manager.Config`）

使用 `manager.DefaultConfig()` 获取默认配置：

| 字段 | 默认值 | 说明 |
|---|---|---|
| `APIPort` | `8080` | `ShardManagerService` gRPC 监听端口。 |
| `NumberOfShards` | `300`（按 `Role`） | 返回各 Role 分片数的函数 `func(shard.Role) int`。 |
| `RebalanceInterval` | `20s` | 后台常规再均衡周期。 |
| `RebalanceRetryInterval` | `10s` | 再均衡出错后的重试延迟。 |
| `RebalanceRate` | `0.02` | 单轮常规再均衡最多迁移的分片比例上限。 |
| `PingTimeout` | `3s` | 分配分片前探测目标 Pod 的超时时间。 |
| `PodHealthCheckInterval` | `1m` | 周期性扫描失效 Pod 的间隔。 |
| `PersistRetryCount` | `100` | 向 `Storage` 持久化状态失败时的最大重试次数。 |
| `PersistRetryInterval` | `3s` | 持久化重试间隔。 |
| `ShutdownPersistTimeout` | `10s` | 关闭时刷盘最终状态的超时时间。 |
| `Metrics` | `NoopManagerMetrics` | 可选的 `ManagerMetrics` 实现。 |
| `Logger` | `slog.Default()` | 结构化日志器。 |

## 传输层与后端组件默认值

### gRPC（`pkg/grpc.DefaultConfig()`）

- `MaxInboundMessageSize`：`32 MiB`（`DefaultMaxInboundMessageSize`）
- `ShutdownTimeout`：`3s`
- 支持自定义 `DialOptions`、`ServerOptions` 以及 Unary/Stream 客户端与服务端拦截器（如 TLS/mTLS、OpenTelemetry、鉴权等）。

### Redis 存储（`pkg/storage/redis.DefaultConfig()`）

- `AssignmentsKey`：`shard_assignments:<role>`（保存分片到 Pod 地址映射的 Redis Hash）
- `PodsKey`：`pods`（保存已注册 Pod 列表的 Redis Hash，使用 Lua 脚本原子替换）
- 通过 Redis Pub/Sub 向监听 `WatchAssignments` 的 Pod 推送分片变更。

### Kubernetes Pod 健康检查（`pkg/health/k8s.DefaultConfig()`）

- `CacheSize`：`500`
- `CacheDuration`：`3s`
- 内置 `singleflight` 合并对同一 Pod 的并发检查。
- **保守 fail-open 策略**：当 Kubernetes API 出现瞬时抖动时，保守认为 Pod 存活，避免误驱逐健康节点。

## 独立 `cmd/shard-manager` 命令

仓库提供了开箱即用的独立 Shard Manager 二进制入口：

| 参数 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `-port` | `SHARD_MANAGER_PORT` | `8080` | gRPC API 监听端口 |
| `-shards` | `SHARD_NUM_SHARDS` | `300` | 每个 Role 的分片数 |
| `-storage` | `SHARD_STORAGE` | `memory` | 存储后端（`memory` 或 `redis`） |
| `-redis-addr` | `SHARD_REDIS_ADDR` | `localhost:6379` | 当 `-storage=redis` 时的 Redis 地址 |
| `-health` | `SHARD_HEALTH` | `local` | 健康检查后端（`local`、`noop` 或 `k8s`） |
| `-kubeconfig` | `KUBECONFIG` | `""` | 当 `-health=k8s` 时的 kubeconfig 路径（留空使用集群内配置） |

Kubernetes + Redis 生产启动示例：

```sh
shard-manager \
  -port 8080 \
  -shards 300 \
  -storage redis \
  -redis-addr redis.default.svc.cluster.local:6379 \
  -health k8s
```

`ManagerServer` 内置注册了 **gRPC Server Reflection** 与标准 **gRPC Health Checking**（`grpc.health.v1.Health`），可直接对接 Kubernetes 原生 gRPC 存活/就绪探针。

## 可观测性与指标

实现 `shard.ShardingMetrics` 与 `shard.ManagerMetrics` 即可对接 Prometheus、OpenTelemetry 等监控系统：

- **Pod 指标**：`SetShards`、`AddShards`、`AddEntities`、`AddSingletons`
- **Manager 指标**：`SetPods`、`SetAssignedShards`、`SetUnassignedShards`、`IncRebalances`、`IncPodHealthChecked`

## 优雅退出检查清单

收到 `SIGINT` / `SIGTERM` 后建议按以下顺序退出：

1. 调用 `sharding.Close(shutdownCtx)` — 停止单例、排空活跃实体（执行各自的 `cleanup` 钩子）、向 Manager 注销并关闭分片监听。
2. 调用 `shardingServer.GracefulStop(shutdownCtx)` — 在 `ShutdownTimeout` 内排空在途 gRPC 请求。
3. Manager 侧：先调用 `managerServer.GracefulStop(shutdownCtx)`（先将健康状态置为 `NOT_SERVING`），再停止 `ShardManager`（在 `ShutdownPersistTimeout` 内持久化最终状态）。

## 构建与测试命令

```sh
make fmt               # gofmt -s -w .
make vet               # go vet ./...
make test              # go test -race -count=1 ./...
REDIS_ADDR=localhost:6379 make test-integration
make bench             # 运行 pkg/shard 与 pkg/grpc 基准测试
make build             # go build ./...
```
