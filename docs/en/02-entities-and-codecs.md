# 02. Entities and Codecs

English | [简体中文](../zh-CN/02-entities-and-codecs.md)

[← Getting Started](01-getting-started.md) · [Documentation Index](../README.md) · [Next: Messaging and Streaming →](03-messaging-and-streaming.md)

This chapter explains how entities are defined, partitioned across shards, managed across their lifecycle, and serialized over the wire.

## Defining an `EntityTypeKey`

An `EntityTypeKey[Msg]` pairs a unique type name with a `MessageCodec[Msg]` and an optional shard hashing function:

```go
// Default: 32-bit FNV-1a hashing
var GuildKey = shard.NewEntityTypeKey("guild", guildCodec)

// Optional: JVM String.hashCode() compatibility for mixed Go/Scala clusters
var LegacyKey = shard.NewEntityTypeKey(
	"legacy-guild",
	guildCodec,
	shard.WithShardIDFunc[Msg](shard.JavaStringShardID),
)
```

> **Tip:** Every pod in the same `Role` must register the same entity type names, codecs, and shard hash functions so routing and decoding agree across the cluster.

## Entity Lifecycle and `BehaviorFunc`

When a message arrives for an `entityID` that is not currently running:

1. If `EntityOptions.LoadEntity` is configured, it is called to decide whether this entity should be activated. Returning `false` discards the message with `ErrMessageDiscarded` (`*MessageDiscardedError`).
2. `BehaviorFunc(ctx, entityID)` runs once to construct the `EntityHandler[Msg]` and an optional `cleanup func(context.Context) error` hook.
3. The entity drains messages from its mailbox until it is stopped by:
   - **Idle passivation**: no activity for `Config.PassivateIdleEntityAfter` (default `1m`), overridable via `EntityOptions.PassivateIdleAfter`.
   - **Shard unassignment**: the Shard Manager moves its shard to another pod.
   - **Graceful shutdown**: `sharding.Close(ctx)` is called.
4. Before releasing the entity, `cleanup` runs (bounded by `Config.EntityTerminationTimeout`, default `3s`).

### Registering with options

Use `shard.RegisterEntity` (passing an optional `EntityOptions[Msg]`) to customize mailbox capacity, concurrency, admission, and interceptors:

```go
unreg, err := shard.RegisterEntity(
	sharding,
	guild.TypeKey,
	guild.Behavior,
	shard.EntityOptions[guild.Msg]{
		MailboxCapacity: 1024, // defaults to DefaultMailboxCapacity (4096); use UnboundedMailbox for unlimited
		Concurrency:     1,    // 1 = sequential actor mailbox; >1 allows concurrent message handling
		LoadEntity: func(msg guild.Msg) bool {
			// Gate lazy activation (e.g., avoid starting an entity for read-only messages)
			_, isReadOnly := msg.(guild.StreamMembers)
			return !isReadOnly
		},
		Interceptor: shard.EntityInterceptor[guild.Msg]{
			AroundMessage: func(ctx context.Context, r shard.Recipient, id string, msg guild.Msg, next func(context.Context) (any, error)) (any, error) {
				return next(ctx)
			},
		},
	},
)
if err != nil {
	return err
}
defer unreg()
```

### Mailbox sizing and backpressure

- When `MailboxCapacity` is `0`, `DefaultMailboxCapacity` (`4096`) is used.
- Pass `shard.UnboundedMailbox` (`math.MaxInt`) if you explicitly want an unbounded queue (use with care to avoid unbounded memory growth).
- When a bounded mailbox is full, callers receive `ErrMailboxFull` (`*MailboxFullError`).

### Concurrency safety

- With `Concurrency: 1` (the default), a single goroutine executes `Handle`, so entity state needs no mutex.
- With `Concurrency > 1` (or when a message implements `ConcurrentMessage` returning `true`), multiple calls to `Handle` may run concurrently; protect shared state accordingly.

## Choosing a `MessageCodec`

Every `EntityTypeKey` and `TopicTypeKey` requires a `MessageCodec[Msg]` to serialize messages, replies, business errors, and stream payloads. `shard` ships with three options:

| Codec | Best for | Error preservation |
|---|---|---|
| `JSONCodec[Msg]` | Human-readable Go-only services and quick prototyping | Preserves registered error types via `RegisterError` so `errors.As` works across pods. |
| `ProtoCodec[Msg]` | High-throughput, schema-versioned services using Protocol Buffers | Uses Protobuf wire types; supports typed envelopes or custom error mapping. |
| `UniformCodec[Msg]` | Wrapping an existing binary serializer (e.g., MsgPack, CBOR, Gob) | Delegated to your encode/decode functions. |

### `JSONCodec`

Register every concrete message, reply, stream element, and business error type using stable string tags:

```go
c := shard.NewJSONCodec[Msg]()
shard.RegisterType[Msg, Join](c, "join")
shard.RegisterType[Msg, []string](c, "members")
shard.RegisterType[Msg, string](c, "member")
shard.RegisterError[Msg, *GuildFullError](c, "guild_full")
```

Unregistered business errors still travel safely across pods: `JSONCodec.EncodeError` falls back to a plain error message string.

### `ProtoCodec`

`ProtoCodec[Msg]` wraps Protocol Buffers messages without reflection-heavy JSON overhead. Use `shard.NewProtoCodec[Msg]` when your messages and replies implement `proto.Message` (see `pkg/shard/proto_codec.go` and `pkg/shard/proto_codec_test.go` for full examples).

### `UniformCodec`

When all messages, replies, errors, and stream items share a single encode/decode pair:

```go
codec := shard.UniformCodec[MyMsg](myMarshal, myUnmarshal)
```

## Custom Shard Hashing

A `ShardIDFunc` maps `(entityID, numberOfShards)` to a **1-based** `ShardID` (`1..numberOfShards`). Returning a value outside that range fails sends with `ErrInvalidShardID` (`*InvalidShardIDError`).
