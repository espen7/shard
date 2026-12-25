# 01. Getting Started

English | [简体中文](../zh-CN/01-getting-started.md)

[← Documentation Index](../README.md) · [Next: Entities and Codecs →](02-entities-and-codecs.md)

This chapter covers the core mental model of `shard`, installation requirements, running an in-process entity locally, and launching the included multi-pod examples.

## Prerequisites

- **Go 1.26+**
- Optional (for multi-pod examples and integration tests): **Redis 6+**

Install the module:

```sh
go get github.com/espen7/shard
```

## Core Concepts

`shard` lets you address stateful actors — called **entities** — by a stable string ID without tracking which process currently hosts them:

| Term | Description |
|---|---|
| **Entity** | A stateful actor addressed by a string ID. It processes messages from a bounded mailbox (sequentially by default, or concurrently via `EntityOptions.Concurrency`). |
| **EntityTypeKey** | A typed key (`*shard.EntityTypeKey[Msg]`) binding an entity family to its unique name, `MessageCodec[Msg]`, and shard hash function. |
| **EntityRef** | A lightweight value handle (`shard.EntityRef[Msg]`, obtained via `EntityRefFor`) targeting a single entity ID. |
| **Shard** | A logical bucket numbered `1..NumberOfShards`. Every entity ID hashes deterministically (`FNV1aShardID` by default, or `JavaStringShardID`) to exactly one shard. |
| **Pod** | A running service process (`*shard.Sharding`) that owns assigned shards and hosts their entities. |
| **Role** | An isolation boundary (`shard.Role`). Each role has independent pod membership, shard assignments, and rebalancing. |
| **Shard Manager** | The control-plane component (`pkg/manager`) that tracks pods, decides shard placement, orchestrates safe handoffs, and sweeps dead pods. |
| **Singleton** | A background function (`RegisterSingleton`) guaranteed to run only on the pod owning shard `1`, with automatic failover. |
| **Topic** | A broadcast behavior (`*shard.TopicTypeKey[Msg]`) hosted on every pod in the role. |

An entity is started **lazily** on its first message and passivated when idle (`PassivateIdleEntityAfter`), stopped when its shard moves away, or during graceful shutdown.

## Your First Entity (Local In-Process Runtime)

For local development and unit tests, `shard.NewLocalSharding` runs a single-pod runtime in memory with zero network setup.

### 1. Define messages, errors, codec, and behavior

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
		return nil // flush state here if needed
	}
	return handler, cleanup, nil
}
```

### 2. Start `Sharding` and send messages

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

	sharding, err := shard.NewLocalSharding(ctx, cfg, nil) // nil uses MemoryStorage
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

## Running the Included Examples

The repository ships with two complete Guild applications:

### Simple in-memory example

Start the manager and a single pod in separate terminals:

```sh
# Terminal 1: Shard Manager (in-memory storage)
go run ./examples/simple/cmd/manager

# Terminal 2: Guild pod
go run ./examples/simple/cmd/guild
```

### Multi-pod Redis + gRPC example

With Redis running on `localhost:6379`:

```sh
# Terminal 1: Shard Manager
REDIS_ADDR=localhost:6379 MANAGER_PORT=8080 go run ./examples/complex/cmd/manager

# Terminal 2: Pod A
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54321 go run ./examples/complex/cmd/guild

# Terminal 3: Pod B
REDIS_ADDR=localhost:6379 MANAGER_HOST=localhost MANAGER_PORT=8080 PORT=54322 go run ./examples/complex/cmd/guild
```

### Standalone Shard Manager binary

```sh
go run ./cmd/shard-manager -port 8080 -shards 300 -storage memory -health local
```

## Next Steps

- Learn how to model entity lifecycles and pick a wire codec in [02. Entities and Codecs](02-entities-and-codecs.md).
- Explore request/response, streaming, and auto-restart patterns in [03. Messaging and Streaming](03-messaging-and-streaming.md).
