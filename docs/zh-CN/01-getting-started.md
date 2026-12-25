# 01. 快速入门

[English](../en/01-getting-started.md) | 简体中文

[← 文档中心](../README.zh-CN.md) · [下一章：实体与编解码器 →](02-entities-and-codecs.md)

本章介绍 `shard` 的核心心智模型、环境依赖、如何在本地单进程中运行第一个实体，以及如何启动仓库内置的多 Pod 示例。

## 环境要求

- **Go 1.26+**
- 可选（用于多 Pod 示例与集成测试）：**Redis 6+**

安装依赖：

```sh
go get github.com/espen7/shard
```

## 核心概念

`shard` 让你通过稳定的字符串 ID 寻址有状态执行单元——**实体（Entity）**，无需关心它当前位于哪个节点：

| 术语 | 说明 |
|---|---|
| **Entity（实体）** | 由字符串 ID 寻址的有状态执行单元，从有界邮箱中消费消息（默认串行，也可通过 `EntityOptions.Concurrency` 开启并发）。 |
| **EntityTypeKey（实体类型键）** | 强类型键（`*shard.EntityTypeKey[Msg]`），绑定唯一类型名、`MessageCodec[Msg]` 与分片哈希函数。 |
| **EntityRef（实体引用）** | 绑定单个实体 ID 的轻量值类型句柄（`shard.EntityRef[Msg]`，通过 `EntityRefFor` 获取）。 |
| **Shard（分片）** | 一组实体的逻辑桶，编号为 `1..NumberOfShards`。每个实体 ID 会通过确定性哈希（默认 `FNV1aShardID`，也支持 `JavaStringShardID`）映射到唯一分片。 |
| **Pod（节点）** | 运行 `*shard.Sharding` 的服务进程，托管已分配给它的分片及其中实体。 |
| **Role（角色）** | 逻辑隔离边界（`shard.Role`），每个 Role 拥有独立的 Pod 成员表、分片分配与再均衡状态。 |
| **Shard Manager** | 控制面组件（`pkg/manager`），负责维护 Pod 列表、决策分片放置、编排安全移交与清理失效节点。 |
| **Singleton（集群单例）** | 后台任务（`RegisterSingleton`），保证同一 Role 下仅在持有 `1` 号分片的 Pod 上运行，支持自动故障转移。 |
| **Topic（广播主题）** | 在同一 Role 的所有 Pod 上运行的广播行为（`*shard.TopicTypeKey[Msg]`）。 |

实体会在收到第一条消息时**按需懒加载**启动，并在空闲超时（`PassivateIdleEntityAfter`）后钝化、或在所属分片迁出与节点优雅退出时自动停止。

## 第一个实体（本地单机内存模式）

本地开发与单元测试推荐直接使用 `shard.NewLocalSharding`，无需启动任何网络监听或外部存储。

### 1. 定义消息、业务错误、编解码器与实体行为

```go
package counter

import (
	"context"
	"fmt"

	"github.com/espen7/shard/pkg/shard"
)

type LimitError struct{ Max int }

func (e *LimitError) Error() string {
	return fmt.Sprintf("counter limit %d reached", e.Max)
}

type Msg interface{ isCounterMsg() }
type Add struct{ Delta int }
type Get struct{}

func (Add) isCounterMsg() {}
func (Get) isCounterMsg() {}

func NewCodec() *shard.JSONCodec[Msg] {
	c := shard.NewJSONCodec[Msg]()
	shard.RegisterType[Msg, Add](c, "add")
	shard.RegisterType[Msg, Get](c, "get")
	shard.RegisterType[Msg, int](c, "value")
	shard.RegisterError[Msg, *LimitError](c, "limit_error")
	return c
}

var TypeKey = shard.NewEntityTypeKey("counter", NewCodec())

func Behavior(_ context.Context, entityID string) (shard.EntityHandler[Msg], func(context.Context) error, error) {
	value := 0
	handler := shard.EntityHandlerFunc[Msg](func(_ context.Context, msg Msg) (any, error) {
		switch m := msg.(type) {
		case Add:
			if value+m.Delta > 100 {
				return nil, &LimitError{Max: 100}
			}
			value += m.Delta
			return value, nil
		case Get:
			return value, nil
		default:
			return nil, fmt.Errorf("unknown message %T for counter %s", msg, entityID)
		}
	})
	cleanup := func(context.Context) error {
		return nil // 如有需要，在此处刷盘或释放资源
	}
	return handler, cleanup, nil
}
```

### 2. 启动 `Sharding` 并收发消息

```go
package main

import (
	"context"
	"errors"
	"fmt"

	"github.com/espen7/shard/pkg/shard"
	"yourmodule/counter"
)

func main() {
	ctx := context.Background()
	cfg := shard.DefaultConfig()

	sharding, err := shard.NewLocalSharding(ctx, cfg, nil) // 传入 nil 默认使用 MemoryStorage
	if err != nil {
		panic(err)
	}
	defer sharding.Close(context.Background())

	unreg, err := shard.RegisterEntity(sharding, counter.TypeKey, counter.Behavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(sharding, counter.TypeKey, "orders")
	val, err := shard.Ask[counter.Msg, int](ctx, ref, counter.Add{Delta: 5})
	if err != nil {
		var limitErr *counter.LimitError
		switch {
		case errors.As(err, &limitErr):
			fmt.Println("business error:", limitErr)
		case shard.IsClusterError(err):
			fmt.Println("cluster error:", err)
		default:
			fmt.Println("unexpected error:", err)
		}
		return
	}
	fmt.Println("current value:", val)
}
```

## 运行仓库内置示例

仓库自带两套完整的 Guild（公会）示例应用：

### 单机内存示例（`examples/simple`）

打开两个终端分别启动 Manager 与 Pod：

```sh
# 终端 1：Shard Manager（内存存储）
go run ./examples/simple/cmd/manager

# 终端 2：Guild Pod
go run ./examples/simple/cmd/guild
```

### 多 Pod Redis + gRPC 集群示例（`examples/complex`）

确保本机 `localhost:6379` 已启动 Redis：

```sh
# 终端 1：Shard Manager
REDIS_ADDR=localhost:6379 MANAGER_PORT=8080 go run ./examples/complex/cmd/manager

# 终端 2：Pod A
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54321 go run ./examples/complex/cmd/guild

# 终端 3：Pod B
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54322 go run ./examples/complex/cmd/guild
```

### 独立 Shard Manager 二进制

```sh
go run ./cmd/shard-manager -port 8080 -shards 300 -storage memory -health local
```

## 下一步

- 前往 [02. 实体与编解码器](02-entities-and-codecs.md) 了解生命周期管理与 Codec 选型。
- 前往 [03. 消息通信与流式传输](03-messaging-and-streaming.md) 了解请求/响应、流式通信与自动续传。
