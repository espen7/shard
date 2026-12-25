# 04. Topics, Singletons, and Interceptors

English | [简体中文](../zh-CN/04-topics-singletons-interceptors.md)

[← Messaging and Streaming](03-messaging-and-streaming.md) · [Documentation Index](../README.md) · [Next: Configuration and Operations →](05-configuration-and-operations.md)

Beyond point-to-point sharded entities, `shard` provides broadcast topics, cluster singletons, lifecycle/message interceptors, and message execution traits.

## Topics and Broadcasting

Unlike entities (which live on exactly one pod), a `TopicTypeKey[Msg]` runs on **every pod in the same `Role`**. Broadcasting fans out a message to all pods listed in the assignment table.

### Register a topic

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

### Broadcast messages

```go
b := shard.NewBroadcaster(sharding, announcements)

// Enqueue-acknowledged broadcast to all pods
b.BroadcastTellAck(ctx, "global", Announce{Text: "cache invalidated"})

// Collect one typed result per pod (map[shard.PodAddress]Result[Ack])
results := shard.Broadcast[Announce, Ack](ctx, b, "global", Announce{Text: "ping"})
for pod, res := range results {
	if res.Err != nil {
		log.Printf("pod %s failed: %v", pod, res.Err)
		continue
	}
	log.Printf("pod %s ack: %v", pod, res.Value)
}
```

## Cluster Singletons

A **cluster singleton** runs a background function on **exactly one pod per `Role`** — specifically the pod that currently owns **shard `1`** and is not shutting down.

```go
sharding.RegisterSingleton("scheduler", func(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return // shard 1 moved away or pod is shutting down
		case <-ticker.C:
			runScheduledJob(ctx)
		}
	}
})
```

### Lifecycle guarantees

- When shard `1` is assigned to a pod, `Sharding` starts all registered singletons, each in its own goroutine.
- When shard `1` is unassigned or the pod begins `Close(ctx)`, the singleton's `ctx` is cancelled and `Sharding` waits for it to return.
- Always honor `ctx.Done()` promptly so shard handoffs complete quickly and never run two instances simultaneously.

## Entity Interceptors

`EntityInterceptor` lets you wrap entity lifetimes (`AroundEntity`) and individual message executions (`AroundMessage`) for logging, tracing, metrics, panic recovery, or authorization.

### Per-entity interceptor

Pass `EntityInterceptor[Msg]` via `EntityOptions.Interceptor` when registering an entity or topic.

### Global interceptor

Configure `Config.EntityInterceptor` (`EntityInterceptor[any]`) to apply cross-cutting logic to every entity and topic on the pod:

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

When both global and per-entity interceptors are set, `ChainInterceptors` runs the global interceptor as the outer wrapper and the per-entity interceptor inside it.

## Message Execution Traits

Individual message types can implement optional marker interfaces:

| Interface | Method | Behavior |
|---|---|---|
| `ConcurrentMessage` | `IsConcurrent() bool` | When returning `true`, bypasses the entity's `Concurrency` limit so read-only or independent commands can execute concurrently. |
| `UninterruptibleMessage` | `IsUninterruptible() bool` | When returning `true`, processing runs to completion even if the sender cancels its `context.Context`. |

Example:

```go
type ReadSnapshot struct{}

func (ReadSnapshot) isGuildMsg()        {}
func (ReadSnapshot) IsConcurrent() bool { return true }

type CommitOrder struct{}

func (CommitOrder) isGuildMsg()             {}
func (CommitOrder) IsUninterruptible() bool { return true }
```
