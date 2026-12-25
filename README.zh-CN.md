# shard

[English](README.md) | 简体中文

**轻量级 Go 分布式实体分片引擎，基于 goroutine、channel 与 gRPC 构建。**

`shard` 让你可以通过稳定的字符串 ID 寻址有状态执行单元——**实体（Entity）**，并与之通信而无需关心它当前位于哪个节点。集群会自动将实体分布到各个 Pod 上，在节点扩缩容或故障时迁移它们，并严格保证**同一时刻任意实体至多只有一个实例存活**。

它的设计灵感源自 [Akka Cluster Sharding](https://doc.akka.io/docs/akka/current/typed/cluster-sharding.html)，并结合地道 Go（1.26+）惯用法进行了精简：实体是由有界邮箱驱动的普通 `EntityHandler` 函数，请求/响应是标准的 `context.Context` 感知调用，流式通信则基于 `Stream[T]` 与 Go `iter.Seq2`（`All(ctx)`）。

---

## 目录

- [核心概念](#核心概念)
- [核心特性](#核心特性)
- [协同工作原理](#协同工作原理)
- [包结构](#包结构)
- [快速开始](#快速开始)
- [消息通信模式](#消息通信模式)
- [配置说明](#配置说明)
- [可插拔组件](#可插拔组件)
- [再均衡机制](#再均衡机制)
- [构建与测试](#构建与测试)
- [开源协议](#开源协议)

---

## 核心概念

如果你熟悉 Akka Cluster Sharding，可以按如下心智模型直接对应：

| shard | Akka 对应概念 | 说明 |
|---|---|---|
| **Entity（实体）** | Sharded actor | 由字符串 ID 寻址的有状态单元，从有界邮箱中消费消息（默认串行，也可通过 `EntityOptions.Concurrency` 开启并发）。 |
| **EntityTypeKey（实体类型键）** | Entity type key | 强类型键（`*EntityTypeKey[Msg]`），将一类实体与其名称、`MessageCodec[Msg]` 及分片哈希函数绑定。 |
| **EntityRef（实体引用）** | EntityRef | 绑定单个实体 ID 的轻量值类型句柄（`EntityRef[Msg]`，通过 `EntityRefFor` 获取）。 |
| **Shard（分片）** | Shard | 一组实体的逻辑桶（`1..NumberOfShards`）。实体 ID 会通过确定性哈希（默认 `FNV1aShardID`，也支持 `JavaStringShardID`）映射到唯一分片。 |
| **Pod（节点）** | Cluster node | 托管已分配分片及其中实体的服务进程（`*shard.Sharding`）。 |
| **Role（角色）** | Cluster node role | 逻辑隔离边界（`shard.Role`），每个 Role 拥有独立的 Pod 成员表、分片分配与再均衡状态。 |
| **Shard Manager** | Shard coordinator | 控制面组件（`pkg/manager`），负责决定分片到 Pod 的归属、编排再均衡并清理已下线节点。 |
| **Singleton（集群单例）** | Cluster Singleton | 后台任务（`RegisterSingleton`），保证同一时刻仅在持有 `1` 号分片的 Pod 上运行，并支持自动故障转移。 |
| **Topic（广播主题）** | Distributed Pub/Sub | 在每个 Pod 上注册的行为（`*TopicTypeKey[Msg]`），广播消息会扇出到同一 Role 下的所有 Pod。 |

实体会在收到第一条消息时**按需懒加载**启动（可通过 `EntityOptions.LoadEntity` 控制准入），并在空闲超时（`PassivateIdleEntityAfter`）后钝化、或在所属分片迁出与节点优雅退出时停止。

## 核心特性

- **位置透明的消息通信** — 通过 `EntityRefFor(sharding, typeKey, entityID)` 获取实体引用；自动路由到目标 Pod，并在分片迁移期间透明重试。
- **单写者保证（Single-writer）** — `ShardManager` 会先从旧 Pod 排空并卸载分片，再分配给新 Pod，确保实体不会同时在两处运行。
- **请求/响应与发后即忘** — `Ask` 等待强类型响应（支持通过 `errors.As` 还原业务错误，并通过 `IsClusterError` 区分集群错误）；`Tell` 通过常驻 `SendBatch` 流异步无 ACK 发送；`TellAck` 等待目标邮箱入队确认。
- **双向流式通信** — 基于 `Stream[T]` 与 `stream.All(ctx)` 支持服务端流（`AskStream`）、客户端流（`TellStream`）与双向流（`AskDuplex`）。
- **断线自动续传流** — `AskStreamAutoRestart` 与 `AskDuplexAutoRestart` 在遇到分片迁移触发的 `ErrStreamCancelled` 时，自动依据游标恢复流。
- **集群单例** — 通过 `RegisterSingleton` 在持有 `1` 号分片的 Pod 上运行后台任务，并在节点变更时自动转移。
- **主题广播** — 向同一 Role 下所有 Pod 广播单向消息（`BroadcastTellAck`）或收集每个 Pod 的强类型响应（`Broadcast`）。
- **Role 隔离与平滑再均衡** — 按 `Role` 隔离状态（Role 不匹配的分配/卸载请求返回 `codes.FailedPrecondition`），支持滚动发布版本感知、`PodsHealth` 检查与故障自愈。
- **完备的实体运行时** — 支持有界邮箱（`DefaultMailboxCapacity = 4096` 或 `UnboundedMailbox`）、`ConcurrentMessage` / `UninterruptibleMessage` 消息特性、`EntityInterceptor`（`AroundEntity`、`AroundMessage`）及空闲回收。
- **全组件可插拔** — 存储、编解码器、传输层、健康检查与指标接口均内置开箱即用的实现。
- **原生 Go 并发模型** — 基于标准 `context.Context` 超时与取消、结构化 goroutine 生命周期管理与 `log/slog`。

## 协同工作原理

```text
                    ┌────────────────────┐
                    │   Shard Manager    │  decides shard -> pod placement,
                    │  (control plane)   │  rebalances, checks PodsHealth
                    └─────────┬──────────┘
                              │ assign / unassign shards
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
        ┌──────────┐    ┌──────────┐    ┌──────────┐
        │  Pod A   │    │  Pod B   │    │  Pod N   │
        │ shards   │    │ shards   │    │ shards   │
        │ 1,2,3    │◄──►│ 4,5,6    │◄──►│ ...      │  pod-to-pod gRPC
        │ entities │    │ entities │    │ entities │  (data plane)
        └──────────┘    └──────────┘    └──────────┘
              ▲               ▲               ▲
              │               │               │ WatchAssignments
              └───────────────┼───────────────┘
                              │ shared, durable
                    ┌─────────┴──────────┐
                    │      Storage       │  assignments + pod registry
                    └────────────────────┘
```

- **Pod** 向 **Shard Manager**（`ShardManagerService`）注册自身，并通过 **Storage**（`WatchAssignments`）监听实时的分片路由表。
- **Shard Manager** 将 Pod 列表与分片分配持久化至 **Storage** 并协调分片迁移；各 Pod 在本地计算 `ShardID(entityID, NumberOfShards)`，并依据本地缓存的路由表直接转发请求。
- **数据面无 Manager 单点依赖** — Pod 间实体通信直接通过可插拔传输层（默认 `pkg/grpc`）点对点发送；即便 `ShardManager` 重启，已分配分片上的业务流量仍可持续处理。
- 组件职责与故障恢复的更多细节请参见 [docs/architecture.md](docs/architecture.md)。

## 包结构

| 包 / 目录 | 用途 |
|---|---|
| `pkg/shard` | 核心类型、错误定义、`Stream[T]`、编解码器（`JSONCodec`、`ProtoCodec`、`UniformCodec`）、`Sharding` 运行时、`EntityRef`、`Broadcaster`、`MemoryStorage` 及本地调试辅助工具（`NewLocalSharding`、`LocalPods`）。 |
| `pkg/manager` | `ShardManager` 生命周期、启动恢复、`PodsHealth` 巡检与滚动升级感知的再均衡编排器。 |
| `pkg/grpc` | gRPC 传输层（`GrpcPods`、`ShardingServer`、`ManagerClient`、`ManagerServer`），内置 reflection 与标准健康检查，以及 `pkg/grpc/gen/` 生成代码。 |
| `pkg/storage/redis` | 基于 Redis Hash、Lua 原子替换与 Pub/Sub 通知的 `Storage` 实现。 |
| `pkg/health/k8s` | 基于 Kubernetes Pod 状态的存活检查器（含 TTL 缓存、`singleflight` 与保守 fail-open 策略）。 |
| `cmd/shard-manager` | 独立的 Shard Manager 二进制入口，支持 `memory` / `redis` 存储与 `local` / `noop` / `k8s` 健康检查。 |
| `api/proto/shard/v1` | Protobuf 服务与通信协议定义（`sharding.proto`、`shard_manager.proto`）。 |
| `internal/` | 内部私有包 `hub` 与 `rebalance`。 |
| `examples/` | 可运行的 `simple`（内存模式）与 `complex`（Redis 多 Pod 模式）Guild 示例。 |
| `docs/` | 完整中英文分章节教程（[docs/README.zh-CN.md](docs/README.zh-CN.md)）与架构设计说明（[docs/architecture.zh-CN.md](docs/architecture.zh-CN.md)）。 |
| `test/integration/` | 基于真实 TCP gRPC 的多 Pod 集群端到端集成测试。 |

## 快速开始

环境要求：**Go 1.26+**

```sh
go get github.com/espen7/shard

# 可选后端子模块（独立 go.mod，避免污染主模块依赖）
go get github.com/espen7/shard/pkg/storage/redis
go get github.com/espen7/shard/pkg/health/k8s
```

### 定义一个实体

实体由消息接口、`MessageCodec`、强类型 `*EntityTypeKey[Msg]` 以及返回 `EntityHandler` 的 `BehaviorFunc` 组成：

```go
package guild

import (
	"context"
	"fmt"

	"github.com/espen7/shard/pkg/shard"
)

type GuildFullError struct{ MaxMembers int }

func (e *GuildFullError) Error() string {
	return fmt.Sprintf("guild is full (max %d members)", e.MaxMembers)
}

type Msg interface{ isGuildMsg() }
type Join struct{ UserID string }
type StreamMembers struct{}

func (Join) isGuildMsg()          {}
func (StreamMembers) isGuildMsg() {}

func NewCodec() *shard.JSONCodec[Msg] {
	c := shard.NewJSONCodec[Msg]()
	shard.RegisterType[Msg, Join](c, "join")
	shard.RegisterType[Msg, StreamMembers](c, "stream_members")
	shard.RegisterType[Msg, []string](c, "members")
	shard.RegisterType[Msg, string](c, "member")
	shard.RegisterError[Msg, *GuildFullError](c, "guild_full")
	return c
}

var TypeKey = shard.NewEntityTypeKey("guild", NewCodec())

func Behavior(_ context.Context, entityID string) (shard.EntityHandler[Msg], func(context.Context) error, error) {
	members := make([]string, 0)
	handler := shard.EntityHandlerFunc[Msg](func(_ context.Context, msg Msg) (any, error) {
		switch m := msg.(type) {
		case Join:
			if len(members) >= 5 {
				return nil, &GuildFullError{MaxMembers: 5}
			}
			members = append(members, m.UserID)
			return members, nil
		case StreamMembers:
			return shard.Streamed[string]{
				Run: func(_ context.Context, emit func(string) error) error {
					for _, u := range members {
						if err := emit(u); err != nil {
							return err
						}
					}
					return nil
				},
			}, nil
		default:
			return nil, fmt.Errorf("unknown message %T for %s", msg, entityID)
		}
	})
	return handler, nil, nil
}
```

### 本地启动并收发消息

```go
cfg := shard.DefaultConfig()
sharding, err := shard.NewLocalSharding(ctx, cfg, nil) // 传入 nil 时默认使用 MemoryStorage
if err != nil {
	return err
}
defer sharding.Close(context.Background())

unreg, err := shard.RegisterEntity(sharding, guild.TypeKey, guild.Behavior)
if err != nil {
	return err
}
defer unreg()

ref := shard.EntityRefFor(sharding, guild.TypeKey, "guild1")
members, err := shard.Ask[guild.Msg, []string](ctx, ref, guild.Join{UserID: "user1"})
if err != nil {
	var fullErr *guild.GuildFullError
	switch {
	case errors.As(err, &fullErr):
		// 处理实体返回的强类型业务错误
	case shard.IsClusterError(err):
		// 处理集群/传输层错误（例如 ErrAskTimeout、ErrMailboxFull）
	}
}
_ = members
```

### 运行仓库内置示例

完整的单机内存示例位于 [`examples/simple`](examples/simple/guild/guild.go)，基于 Redis + gRPC 的多 Pod 集群示例位于 `examples/complex`：

```sh
# 1) 内存模式单机示例（两个终端）
go run ./examples/simple/cmd/manager
go run ./examples/simple/cmd/guild

# 2) 多 Pod Redis 示例（需先启动 localhost:6379 的 Redis）
REDIS_ADDR=localhost:6379 MANAGER_PORT=8080 go run ./examples/complex/cmd/manager
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54321 go run ./examples/complex/cmd/guild
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54322 go run ./examples/complex/cmd/guild

# 3) 独立 Shard Manager 二进制
go run ./cmd/shard-manager -port 8080 -shards 300 -storage memory -health local
```

## 消息通信模式

```go
ref := shard.EntityRefFor(sharding, MyEntityTypeKey, "id")

// 发后即忘（异步写入传输队列即返回，不等远端入队确认）
err := ref.Tell(ctx, DoSomething{})

// 带入队确认的 Tell（消息写入目标实体邮箱后即返回）
err = ref.TellAck(ctx, DoSomething{})

// 请求 / 响应（等待实体返回强类型结果）
res, err := shard.Ask[MyMsg, Res](ctx, ref, Ask{})

// 服务端流：实体通过 shard.Streamed[Event] 持续输出 Stream[Event]
stream, err := shard.AskStream[MyMsg, Event](ctx, ref, Subscribe{})
if err == nil {
	for ev, iterErr := range stream.All(ctx) {
		if iterErr != nil {
			break
		}
		_ = ev
	}
}

// 客户端流：向实体持续推送 Stream[MyMsg]
err = ref.TellStream(ctx, shard.StreamFromSlice([]MyMsg{EventMsg(1), EventMsg(2)}))

// 双向流：实体端处理 shard.Duplex[In, Event]
duplex, err := shard.AskDuplex[MyMsg, In, Event](ctx, ref, OpenChat{}, inStream)

// 断线自动续传流：若流因再均衡返回 ErrStreamCancelled，则自动携带最新游标重建
resumed := shard.AskStreamAutoRestart[MyMsg, int64, Event](
	ctx, ref, 0,
	func(cursor int64) MyMsg { return ReadFrom{Offset: cursor} },
	func(_ int64, ev Event) int64 { return ev.Offset },
)
// 双向流自动续传可使用 shard.AskDuplexAutoRestart。
```

向所有 Pod 广播 Topic 消息以及注册集群单例：

```go
// 在当前 Role 的每个 Pod 上运行的广播主题
announcements := shard.NewTopicTypeKey("announcements", codec)
unregTopic, err := shard.RegisterTopic(sharding, announcements, topicBehavior)
defer unregTopic()

broadcaster := shard.NewBroadcaster(sharding, announcements)
broadcaster.BroadcastTellAck(ctx, "news", Announce{Text: "deploy finished"})
perPod := shard.Broadcast[Announce, Ack](ctx, broadcaster, "news", Ping{})

// 集群单例：仅在持有 1 号分片的 Pod 上运行，支持自动故障转移
sharding.RegisterSingleton("scheduler", func(ctx context.Context) {
	runScheduler(ctx)
})
```

## 配置说明

Pod 侧（[`Config`](pkg/shard/config.go)）：

| 配置项 | 默认值 | 含义 |
|---|---|---|
| `Role` | `"default"`（`DefaultRole`） | 逻辑分组 / 隔离边界标识。 |
| `NumberOfShards` | `300` | 每个 Role 的分片总数（`1..NumberOfShards`），集群内需保持一致。 |
| `SelfHost` / `ShardingPort` | `"localhost"` / `54321` | 当前 Pod 对外通告的主机地址与 gRPC 端口。 |
| `ShardManagerHost` / `ShardManagerPort` | `"localhost"` / `8080` | Shard Manager gRPC 连接地址。 |
| `ServerVersion` | `"1.0.0"` | 滚动升级期间用于版本感知分配的 Pod 版本号。 |
| `PassivateIdleEntityAfter` | `1m` | 实体空闲多久后触发自动钝化。 |
| `EntityTerminationTimeout` | `3s` | 排空停止实体时的优雅退出宽限时间。 |
| `AskTimeout` | `10s` | `Ask` / `TellAck` 默认超时时间（设为 `NoAskTimeout` 可禁用）。 |
| `UnregisterRetryInterval` / `UnregisterRetryCount` | `3s` / `5` | 节点优雅注销的重试间隔与最大次数。 |

Manager 侧（[`Config`](pkg/manager/config.go)）：

| 配置项 | 默认值 | 含义 |
|---|---|---|
| `APIPort` | `8080` | Shard Manager gRPC API 监听端口。 |
| `NumberOfShards` | `300`（按 `Role`） | 分片数配置函数 `func(shard.Role) int`。 |
| `RebalanceInterval` / `RebalanceRetryInterval` | `20s` / `10s` | 后台常规再均衡巡检周期与出错重试间隔。 |
| `RebalanceRate` | `0.02` | 单次常规再均衡最多迁移的分片比例上限。 |
| `PingTimeout` | `3s` | 分配分片前对目标 Pod 发起存活探测的超时时间。 |
| `PodHealthCheckInterval` | `1m` | 周期性扫描失效 Pod 的间隔。 |
| `PersistRetryCount` / `PersistRetryInterval` | `100` / `3s` | 状态写入 `Storage` 失败时的持久化重试策略。 |
| `ShutdownPersistTimeout` | `10s` | 关闭时持久化状态的超时时间。 |

后端组件与独立命令默认配置：
- **gRPC（`pkg/grpc.DefaultConfig()`）**：`MaxInboundMessageSize = 32 MiB`、`ShutdownTimeout = 3s`。
- **Redis（`pkg/storage/redis.DefaultConfig()`）**：`AssignmentsKey = "shard_assignments:<role>"`、`PodsKey = "pods"`。
- **Kubernetes 健康检查（`pkg/health/k8s.DefaultConfig()`）**：`CacheSize = 500`、`CacheDuration = 3s`。
- **独立 Shard Manager（[`cmd/shard-manager`](cmd/shard-manager/main.go)）**：

| 参数 | 环境变量 | 默认值 | 说明 |
|---|---|---|---|
| `-port` | `SHARD_MANAGER_PORT` | `8080` | gRPC API 监听端口 |
| `-shards` | `SHARD_NUM_SHARDS` | `300` | 每个 Role 的分片数 |
| `-storage` | `SHARD_STORAGE` | `memory` | 存储后端（`memory\|redis`） |
| `-redis-addr` | `SHARD_REDIS_ADDR` | `localhost:6379` | 当 `-storage=redis` 时的 Redis 地址 |
| `-health` | `SHARD_HEALTH` | `local` | Pod 健康检查后端（`local\|noop\|k8s`） |
| `-kubeconfig` | `KUBECONFIG` | `""` | 当 `-health=k8s` 时的 kubeconfig 路径（留空使用集群内配置） |

## 可插拔组件

所有核心扩展点均以接口形式提供，并附带内置实现：

| 接口 | 内置实现 |
|---|---|
| `shard.Storage` | `shard.MemoryStorage`（`pkg/shard`）、`redis.Storage`（`pkg/storage/redis`） |
| `shard.MessageCodec[Msg]` | `shard.JSONCodec[Msg]`、`shard.ProtoCodec[Msg]`、`shard.UniformCodec[Msg]`（`pkg/shard`） |
| `shard.Pods` | `GrpcPods`（`pkg/grpc`）、`shard.LocalPods` / `shard.NoopPods`（`pkg/shard`） |
| `shard.PodsHealth` | `shard.PingPodsHealth`、`shard.NoopPodsHealth`（`pkg/shard`）、`k8s.PodsHealth`（`pkg/health/k8s`） |
| `shard.ShardManagerClient` | `ManagerClient`（`pkg/grpc`）、`shard.LocalShardManagerClient`（`pkg/shard`） |
| `shard.ShardingMetrics` / `shard.ManagerMetrics` | `shard.NoopShardingMetrics`、`shard.NoopManagerMetrics`（`pkg/shard`） |

`shard.NewLocalSharding`（底层使用 `LocalPods` 与 `LocalShardManagerClient`）无需启动网络或外部存储即可在单进程内运行完整分片运行时，非常便于本地开发与单元测试。

## 再均衡机制

`ShardManager` 在保障单写者语义的同时维持各 `Role` 的负载均衡：

1. **分片放置与滚动升级** — 优先分配尚未归属的分片；随后每轮最多按 `RebalanceRate` 迁移分片以均衡负载。当集群中存在多个 `ServerVersion`（滚动发布期间）时，常规迁移会暂停，未分配分片仅优先分配给最高版本的 Pod。
2. **安全移交（Safe handoff）** — 迁移分片前会先对相关 Pod 进行存活探测，随后**先向旧 Pod 调用 `UnassignShards`** 排空并停止本地实体，仅对成功卸载的分片再调用 `AssignShards`。
3. **故障自愈** — 发送失败时会通过 `NotifyUnhealthyPod` 上报异常 Pod；Manager 调用 `PodsHealth` 确认其已下线后将其注销，并将分片重新分配到存活节点。
4. **迁移期间的流处理** — 正在进行中的响应流若因再均衡或节点失联而中断，会向上层返回 `ErrStreamCancelled`，`AskStreamAutoRestart` 与 `AskDuplexAutoRestart` 会捕获该错误并依据游标自动续传。

## 构建与测试

可直接使用 `Makefile` 目标或运行对应的 Go 命令：

```sh
# 代码格式化、静态检查与 Lint
gofmt -s -w .          # 或: make fmt
go vet ./...           # 或: make vet
make lint              # 对全部子模块运行 golangci-lint

# 单元测试（启用竞态检测）
go test -race -count=1 ./...   # 或: make test

# 集成测试（Redis 存储测试需通过 REDIS_ADDR 指定 Redis 地址）
REDIS_ADDR=localhost:6379 go test -race -tags=integration -count=1 ./...   # 或: make test-integration

# 基准测试
go test -run=^$ -bench=. -benchmem ./pkg/shard ./pkg/grpc   # 或: make bench

# 重新生成 Protobuf 代码（需在 PATH 中配置 buf、protoc-gen-go、protoc-gen-go-grpc）
go generate ./...      # 或: make proto

# 构建与整理依赖
go build ./... && go mod tidy   # 或: make build && make tidy
```

测试套件完整覆盖了实体生命周期、流式传输与取消语义、集群单例、主题广播、再均衡算法，以及位于 `test/integration/` 的多 Pod 真实 TCP gRPC 端到端集成测试。

## 开源协议

本项目基于 [Apache License 2.0](LICENSE) 开源发布，版本变更记录见 [CHANGELOG.md](CHANGELOG.md)。
