# 04. 广播主题、集群单例与拦截器

[English](../en/04-topics-singletons-interceptors.md) | 简体中文

[← 消息通信与流式传输](03-messaging-and-streaming.md) · [文档中心](../README.zh-CN.md) · [下一章：配置与运维部署 →](05-configuration-and-operations.md)

除了点对点的分片实体外，`shard` 还提供了广播主题（Topic）、集群单例（Singleton）、生命周期/消息拦截器（Interceptor）以及消息执行特性接口。

## 广播主题（Topic）

与仅存在于单个 Pod 上的实体不同，`TopicTypeKey[Msg]` 会运行在同一 `Role` 下的**每一个 Pod** 上。广播会将消息扇出到当前分片分配表中的所有 Pod。

### 注册 Topic

```go
announcements := shard.NewTopicTypeKey("announcements", announcementCodec)

unreg, err := shard.RegisterTopic(sharding, announcements, func(_ context.Context, topicID string) (shard.EntityHandler[Announce], func(context.Context) error, error) {
	handler := shard.EntityHandlerFunc[Announce](func(_ context.Context, msg Announce) (any, error) {
		log.Printf("topic %s received: %s", topicID, msg.Text)
		return Ack{OK: true}, nil
	})
	return handler, nil, nil
})
if err != nil {
	return err
}
defer unreg()
```

### 发送广播

```go
b := shard.NewBroadcaster(sharding, announcements)

// 带入队确认广播到所有 Pod
b.BroadcastTellAck(ctx, "global", Announce{Text: "cache invalidated"})

// 收集每个 Pod 的强类型响应（map[shard.PodAddress]Result[Ack]）
results := shard.Broadcast[Announce, Ack](ctx, b, "global", Announce{Text: "ping"})
for pod, res := range results {
	if res.Err != nil {
		log.Printf("pod %s failed: %v", pod, res.Err)
		continue
	}
	log.Printf("pod %s ack: %v", pod, res.Value)
}
```

## 集群单例（Singleton）

**集群单例**保证同一 `Role` 下某一后台任务**同一时刻只在一个 Pod 上运行**——具体而言，就是当前持有 **`1` 号分片**且未处于关闭状态的 Pod。

```go
sharding.RegisterSingleton("scheduler", func(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return // 1 号分片已迁出或当前 Pod 正在关闭
		case <-ticker.C:
			runScheduledJob(ctx)
		}
	}
})
```

### 生命周期保证

- 当 Pod 获得 `1` 号分片时，`Sharding` 会为每个已注册单例启动独立 goroutine。
- 当 `1` 号分片被卸载或 Pod 开始执行 `Close(ctx)` 时，单例的 `ctx` 会被取消，且 `Sharding` 会等待其退出。
- 请务必及时响应 `ctx.Done()`，以确保分片移交快速完成且不会出现双实例同时运行。

## 实体拦截器（EntityInterceptor）

`EntityInterceptor` 可以包裹实体生命周期（`AroundEntity`）与单条消息处理（`AroundMessage`），非常适合日志、链路追踪、指标采集、panic 恢复与鉴权。

### 实体级拦截器

在注册实体或 Topic 时通过 `EntityOptions.Interceptor` 传入 `EntityInterceptor[Msg]`。

### 全局拦截器

通过 `Config.EntityInterceptor`（`EntityInterceptor[any]`）为 Pod 上的所有实体和 Topic 统一挂载横切逻辑：

```go
cfg := shard.DefaultConfig()
cfg.EntityInterceptor = shard.EntityInterceptor[any]{
	AroundEntity: func(ctx context.Context, r shard.Recipient, id string, next func(context.Context) error) error {
		slog.Info("entity start", "type", r.Name(), "id", id)
		err := next(ctx)
		slog.Info("entity stop", "type", r.Name(), "id", id, "err", err)
		return err
	},
	AroundMessage: func(ctx context.Context, r shard.Recipient, id string, msg any, next func(context.Context) (any, error)) (any, error) {
		start := time.Now()
		res, err := next(ctx)
		slog.Debug("message handled", "type", r.Name(), "id", id, "dur", time.Since(start), "err", err)
		return res, err
	},
}
```

当全局拦截器与实体级拦截器同时存在时，`ChainInterceptors` 会将全局拦截器作为外层、实体级拦截器作为内层串联执行。

## 消息执行特性接口

单个消息类型可以选择实现以下可选接口：

| 接口 | 方法 | 行为说明 |
|---|---|---|
| `ConcurrentMessage` | `IsConcurrent() bool` | 返回 `true` 时绕过实体的 `Concurrency` 限制，允许只读或无冲突命令并发执行。 |
| `UninterruptibleMessage` | `IsUninterruptible() bool` | 返回 `true` 时即使调用方取消了 `context.Context`，当前消息仍会执行完毕。 |

示例：

```go
type ReadSnapshot struct{}

func (ReadSnapshot) isGuildMsg()        {}
func (ReadSnapshot) IsConcurrent() bool { return true }

type CommitOrder struct{}

func (CommitOrder) isGuildMsg()             {}
func (CommitOrder) IsUninterruptible() bool { return true }
```
