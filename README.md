# shard

English | [简体中文](README.zh-CN.md)

**Lightweight distributed entity sharding for Go, built on goroutines, channels, and gRPC.**

`shard` lets you address stateful actors — called **entities** — by a stable ID and talk to them without knowing which pod they live on. The cluster distributes entities across pods, moves them when pods join or leave, and guarantees that **at most one instance of any entity is alive at a time**.

It is inspired by [Akka Cluster Sharding](https://doc.akka.io/docs/akka/current/typed/cluster-sharding.html), distilled into idiomatic Go (1.26+): entities are plain `EntityHandler` functions backed by bounded mailboxes, request/response is an ordinary `context.Context`-aware Go call, and streaming uses `Stream[T]` with Go `iter.Seq2` (`All(ctx)`).

---

## Table of contents

- [Core concepts](#core-concepts)
- [Features](#features)
- [How it fits together](#how-it-fits-together)
- [Packages](#packages)
- [Quick start](#quick-start)
- [Messaging patterns](#messaging-patterns)
- [Configuration](#configuration)
- [Pluggable components](#pluggable-components)
- [Rebalancing](#rebalancing)
- [Building and testing](#building-and-testing)
- [License](#license)

---

## Core concepts

If you know Akka Cluster Sharding, the mental model maps directly:

| shard | Akka equivalent | Description |
|---|---|---|
| **Entity** | Sharded actor | A stateful unit addressed by a string ID. It drains messages from a bounded mailbox (sequential by default, or concurrent via `EntityOptions.Concurrency`). |
| **EntityTypeKey** | Entity type key | A typed key (`*EntityTypeKey[Msg]`) binding an entity family to its name, `MessageCodec[Msg]`, and shard hash function. |
| **EntityRef** | EntityRef | A lightweight value handle (`EntityRef[Msg]`, obtained via `EntityRefFor`) targeting a single entity ID. |
| **Shard** | Shard | A bucket of entities (`1..NumberOfShards`). An entity ID hashes deterministically (`FNV1aShardID` by default, or `JavaStringShardID`) to exactly one shard. |
| **Pod** | Cluster node | A process (`*shard.Sharding`) that hosts assigned shards and their entities. |
| **Role** | Cluster node role | An isolation boundary (`shard.Role`) with independent pod membership, shard assignments, and rebalancing. |
| **Shard Manager** | Shard coordinator | The control-plane component (`pkg/manager`) that decides which pod owns which shard, orchestrates rebalancing, and sweeps dead pods. |
| **Singleton** | Cluster Singleton | A background function (`RegisterSingleton`) guaranteed to run only on the pod holding shard `1`, with automatic failover. |
| **Topic** | Distributed Pub/Sub | A behavior (`*TopicTypeKey[Msg]`) registered on every pod; broadcasts fan out to all pods in the role. |

An entity is started **lazily** on its first message (optionally gated by `EntityOptions.LoadEntity`) and passivated when idle (`PassivateIdleEntityAfter`), stopped when its shard moves, or on graceful shutdown.

## Features

- **Location-transparent messaging** — obtain an `EntityRef` via `EntityRefFor(sharding, typeKey, entityID)`; routing to the owning pod is automatic, with transparent retries while a shard is in flight.
- **Single-writer guarantee** — `ShardManager` drains and unassigns a shard from its old pod before assigning it to a new one, so an entity never runs in two places at once.
- **Request / response & fire-and-forget** — `Ask` waits for a typed reply (preserving typed business errors via `errors.As` vs. `ClusterError` via `IsClusterError`); `Tell` sends fire-and-forget over the persistent `SendBatch` stream; `TellAck` waits for enqueue acknowledgement.
- **Streaming in both directions** — receive a stream of responses (`AskStream`), push a stream of messages (`TellStream`), or do both (`AskDuplex`) via `Stream[T]` and `stream.All(ctx)`.
- **Auto-restarting streams** — `AskStreamAutoRestart` and `AskDuplexAutoRestart` transparently resume from a caller-managed cursor when `ErrStreamCancelled` occurs during rebalancing.
- **Cluster singletons** — run background processes via `RegisterSingleton` on the pod owning shard `1`, with automatic failover.
- **Topics & broadcast** — deliver a message to every pod hosting a `TopicTypeKey` (`BroadcastTellAck`) or collect one typed result per pod (`Broadcast`).
- **Role isolation & graceful rebalancing** — per-`Role` isolation (mismatched assign/unassign requests rejected with `codes.FailedPrecondition`), version-aware placement during rolling upgrades, `PodsHealth` checks, and self-healing.
- **Rich entity runtime** — bounded mailboxes (`DefaultMailboxCapacity = 4096` or `UnboundedMailbox`), `ConcurrentMessage` / `UninterruptibleMessage` message traits, global & per-entity `EntityInterceptor` (`AroundEntity`, `AroundMessage`), and idle reaping.
- **Pluggable everything** — storage, codecs, transport, pod health checks, and metrics are interfaces with built-in implementations.
- **Go-native concurrency** — standard `context.Context` deadlines and cancellation, structured goroutine lifecycles, and `log/slog`.

## How it fits together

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

- **Pods** register with the **Shard Manager** (`ShardManagerService`) and watch **Storage** (`WatchAssignments`) for the live shard-to-pod assignment table.
- The **Shard Manager** persists pods and assignments in **Storage** and orchestrates shard handoffs; pods compute `ShardID(entityID, NumberOfShards)` locally and route using their cached table.
- **No Manager SPOF on the data plane** — pod-to-pod entity traffic travels directly over the pluggable transport (`pkg/grpc` out of the box), so active pods keep routing and processing messages even if the Shard Manager restarts.
- See [docs/architecture.md](docs/architecture.md) for a deeper breakdown of components and failure handling.

## Packages

| Package / Path | Purpose |
|---|---|
| `pkg/shard` | Core types, errors, `Stream[T]`, codecs (`JSONCodec`, `ProtoCodec`, `UniformCodec`), `Sharding` runtime, `EntityRef`, `Broadcaster`, `MemoryStorage`, and local test helpers (`NewLocalSharding`, `LocalPods`). |
| `pkg/manager` | `ShardManager` lifecycle, startup recovery, `PodsHealth` sweeps, and rolling-update-aware rebalancing orchestrator. |
| `pkg/grpc` | gRPC transport (`GrpcPods`, `ShardingServer`, `ManagerClient`, `ManagerServer`) with reflection and gRPC health checking, plus `pkg/grpc/gen/` generated bindings. |
| `pkg/storage/redis` | Redis-backed `Storage` using hashes, Lua atomic pod replacement, and Pub/Sub assignment notifications. |
| `pkg/health/k8s` | Kubernetes pod liveness checker with TTL caching, `singleflight`, and conservative fail-open behavior. |
| `cmd/shard-manager` | Standalone Shard Manager binary supporting `memory` / `redis` storage and `local` / `noop` / `k8s` health checks. |
| `api/proto/shard/v1` | Protobuf service and wire definitions (`sharding.proto`, `shard_manager.proto`). |
| `internal/` | Private `hub` and `rebalance` packages. |
| `examples/` | Runnable `simple` (in-memory) and `complex` (Redis multi-pod) Guild applications. |
| `docs/` | Full bilingual tutorials ([docs/README.md](docs/README.md)) and architecture notes ([docs/architecture.md](docs/architecture.md)). |
| `test/integration/` | End-to-end multi-pod TCP gRPC cluster tests. |

## Quick start

Requires **Go 1.26+**:

```sh
go get github.com/espen7/shard

# Optional backend submodules (kept out of root go.mod to keep core deps minimal)
go get github.com/espen7/shard/pkg/storage/redis
go get github.com/espen7/shard/pkg/health/k8s
```

### Define an entity

An entity is a message interface, a `MessageCodec`, a typed `*EntityTypeKey[Msg]`, and a `BehaviorFunc` returning an `EntityHandler`:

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

### Start locally and talk to entities

```go
cfg := shard.DefaultConfig()
sharding, err := shard.NewLocalSharding(ctx, cfg, nil) // uses MemoryStorage when nil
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
		// Typed business error returned by the entity
	case shard.IsClusterError(err):
		// Cluster/transport failure (e.g. ErrAskTimeout, ErrMailboxFull)
	}
}
_ = members
```

### Run the included examples

A complete in-memory example lives in [`examples/simple`](examples/simple/guild/guild.go), and a multi-pod Redis + gRPC cluster example lives in `examples/complex`:

```sh
# 1) Simple in-memory example (two terminals)
go run ./examples/simple/cmd/manager
go run ./examples/simple/cmd/guild

# 2) Multi-pod Redis example (requires Redis on localhost:6379)
REDIS_ADDR=localhost:6379 MANAGER_PORT=8080 go run ./examples/complex/cmd/manager
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54321 go run ./examples/complex/cmd/guild
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54322 go run ./examples/complex/cmd/guild

# 3) Standalone Shard Manager binary
go run ./cmd/shard-manager -port 8080 -shards 300 -storage memory -health local
```

## Messaging patterns

```go
ref := shard.EntityRefFor(sharding, MyEntityTypeKey, "id")

// Fire-and-forget (enqueues onto the transport without waiting for remote ACK)
err := ref.Tell(ctx, DoSomething{})

// Enqueue-acknowledged tell (returns once enqueued in the entity's mailbox)
err = ref.TellAck(ctx, DoSomething{})

// Request / response (waits for the entity's typed reply)
res, err := shard.Ask[MyMsg, Res](ctx, ref, Ask{})

// Server-streaming: entity emits a Stream[Event] via shard.Streamed[Event]
stream, err := shard.AskStream[MyMsg, Event](ctx, ref, Subscribe{})
if err == nil {
	for ev, iterErr := range stream.All(ctx) {
		if iterErr != nil {
			break
		}
		_ = ev
	}
}

// Client-streaming: push a Stream[MyMsg] into an entity
err = ref.TellStream(ctx, shard.StreamFromSlice([]MyMsg{EventMsg(1), EventMsg(2)}))

// Bidirectional streaming: entity handles shard.Duplex[In, Event]
duplex, err := shard.AskDuplex[MyMsg, In, Event](ctx, ref, OpenChat{}, inStream)

// Auto-restarting stream: resumes from a cursor if ErrStreamCancelled occurs mid-stream
resumed := shard.AskStreamAutoRestart[MyMsg, int64, Event](
	ctx, ref, 0,
	func(cursor int64) MyMsg { return ReadFrom{Offset: cursor} },
	func(_ int64, ev Event) int64 { return ev.Offset },
)
// Use shard.AskDuplexAutoRestart for auto-restarting bidirectional streams.
```

Broadcast to every pod hosting a topic, and cluster singletons:

```go
// Topic running on every pod in the role
announcements := shard.NewTopicTypeKey("announcements", codec)
unregTopic, err := shard.RegisterTopic(sharding, announcements, topicBehavior)
defer unregTopic()

broadcaster := shard.NewBroadcaster(sharding, announcements)
broadcaster.BroadcastTellAck(ctx, "news", Announce{Text: "deploy finished"})
perPod := shard.Broadcast[Announce, Ack](ctx, broadcaster, "news", Ping{})

// Cluster singleton: runs only on the pod owning shard 1, fails over automatically
sharding.RegisterSingleton("scheduler", func(ctx context.Context) {
	runScheduler(ctx)
})
```

## Configuration

Pod-side ([`Config`](pkg/shard/config.go)):

| Option | Default | Meaning |
|---|---|---|
| `Role` | `"default"` (`DefaultRole`) | Logical pod group / isolation key. |
| `NumberOfShards` | `300` | Total shards per role (`1..NumberOfShards`); keep consistent across the cluster. |
| `SelfHost` / `ShardingPort` | `"localhost"` / `54321` | This pod's advertised address and gRPC port. |
| `ShardManagerHost` / `ShardManagerPort` | `"localhost"` / `8080` | Shard Manager gRPC endpoint. |
| `ServerVersion` | `"1.0.0"` | Used for version-aware placement during rolling upgrades. |
| `PassivateIdleEntityAfter` | `1m` | Idle duration before an inactive entity is passivated. |
| `EntityTerminationTimeout` | `3s` | Grace period for draining entities before cancelling. |
| `AskTimeout` | `10s` | Default `Ask` / `TellAck` deadline (`NoAskTimeout` disables). |
| `UnregisterRetryInterval` / `UnregisterRetryCount` | `3s` / `5` | Retry settings for graceful pod unregistration. |

Manager-side ([`Config`](pkg/manager/config.go)):

| Option | Default | Meaning |
|---|---|---|
| `APIPort` | `8080` | Shard Manager gRPC API port. |
| `NumberOfShards` | `300` (per `Role`) | Shard count function `func(shard.Role) int`. |
| `RebalanceInterval` / `RebalanceRetryInterval` | `20s` / `10s` | Background rebalance interval and error retry delay. |
| `RebalanceRate` | `0.02` | Maximum fraction of shards moved per regular rebalance cycle. |
| `PingTimeout` | `3s` | Per-pod readiness ping timeout before assigning shards. |
| `PodHealthCheckInterval` | `1m` | Periodic dead-pod health sweep interval. |
| `PersistRetryCount` / `PersistRetryInterval` | `100` / `3s` | Durability retries when writing state to `Storage`. |
| `ShutdownPersistTimeout` | `10s` | Timeout for persisting state during shutdown. |

Backend & CLI defaults:
- **gRPC (`pkg/grpc.DefaultConfig()`)**: `MaxInboundMessageSize = 32 MiB`, `ShutdownTimeout = 3s`.
- **Redis (`pkg/storage/redis.DefaultConfig()`)**: `AssignmentsKey = "shard_assignments:<role>"`, `PodsKey = "pods"`.
- **Kubernetes health (`pkg/health/k8s.DefaultConfig()`)**: `CacheSize = 500`, `CacheDuration = 3s`.
- **Standalone Manager ([`cmd/shard-manager`](cmd/shard-manager/main.go))**:

| Flag | Env Var | Default | Description |
|---|---|---|---|
| `-port` | `SHARD_MANAGER_PORT` | `8080` | gRPC API listening port |
| `-shards` | `SHARD_NUM_SHARDS` | `300` | Number of shards per role |
| `-storage` | `SHARD_STORAGE` | `memory` | Storage backend (`memory\|redis`) |
| `-redis-addr` | `SHARD_REDIS_ADDR` | `localhost:6379` | Redis address when `-storage=redis` |
| `-health` | `SHARD_HEALTH` | `local` | Pod health backend (`local\|noop\|k8s`) |
| `-kubeconfig` | `KUBECONFIG` | `""` | Optional kubeconfig path when `-health=k8s` (empty uses in-cluster config) |

## Pluggable components

Every integration point is an interface with built-in implementations:

| Interface | Built-in implementations |
|---|---|
| `shard.Storage` | `shard.MemoryStorage` (`pkg/shard`), `redis.Storage` (`pkg/storage/redis`) |
| `shard.MessageCodec[Msg]` | `shard.JSONCodec[Msg]`, `shard.ProtoCodec[Msg]`, `shard.UniformCodec[Msg]` (`pkg/shard`) |
| `shard.Pods` | `GrpcPods` (`pkg/grpc`), `shard.LocalPods` / `shard.NoopPods` (`pkg/shard`) |
| `shard.PodsHealth` | `shard.PingPodsHealth`, `shard.NoopPodsHealth` (`pkg/shard`), `k8s.PodsHealth` (`pkg/health/k8s`) |
| `shard.ShardManagerClient` | `ManagerClient` (`pkg/grpc`), `shard.LocalShardManagerClient` (`pkg/shard`) |
| `shard.ShardingMetrics` / `shard.ManagerMetrics` | `shard.NoopShardingMetrics`, `shard.NoopManagerMetrics` (`pkg/shard`) |

`shard.NewLocalSharding` (backed by `LocalPods` and `LocalShardManagerClient`) runs a single-pod sharding runtime in-process with zero network setup, making local development and unit testing straightforward.

## Rebalancing

The Shard Manager keeps each `Role` balanced while preserving the single-writer guarantee:

1. **Placement & rolling upgrades** — unassigned shards are placed first; then at most `RebalanceRate` of shards move per pass to even out load. During a rolling upgrade (mixed `ServerVersion` values), regular rebalancing pauses and unassigned shards go to the highest-version pods first.
2. **Safe handoff** — before assigning a shard to a new pod, the manager pings involved pods, calls `UnassignShards` on the old pod first (draining and stopping its local entities), and calls `AssignShards` only for shards whose unassignment succeeded.
3. **Self-healing** — failed sends report the target pod via `NotifyUnhealthyPod`; the manager checks it through `PodsHealth`, unregisters it only when confirmed dead, and rebalances its shards onto surviving pods.
4. **Streaming during moves** — an active stream interrupted by a rebalance or pod loss surfaces `ErrStreamCancelled`, which `AskStreamAutoRestart` and `AskDuplexAutoRestart` use to resume automatically from the last cursor.

## Building and testing

Use the `Makefile` targets or run Go commands directly:

```sh
# Format, static analysis & linter
gofmt -s -w .          # or: make fmt
go vet ./...           # or: make vet
make lint              # runs golangci-lint across all modules

# Unit tests (race detector enabled)
go test -race -count=1 ./...   # or: make test

# Integration tests (requires Redis via REDIS_ADDR for Redis storage tests)
REDIS_ADDR=localhost:6379 go test -race -tags=integration -count=1 ./...   # or: make test-integration

# Benchmarks
go test -run=^$ -bench=. -benchmem ./pkg/shard ./pkg/grpc   # or: make bench

# Regenerate protobuf code (requires buf, protoc-gen-go, protoc-gen-go-grpc on PATH)
go generate ./...      # or: make proto

# Build & tidy modules
go build ./... && go mod tidy   # or: make build && make tidy
```

The test suite exercises entity lifecycles, streaming and cancellation semantics, cluster singletons, topic broadcasts, the rebalancing algorithm, and end-to-end multi-pod TCP gRPC clusters in `test/integration/`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [CHANGELOG.md](CHANGELOG.md) for release notes.
