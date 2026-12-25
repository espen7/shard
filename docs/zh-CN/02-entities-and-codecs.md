# 02. 实体与编解码器

[English](../en/02-entities-and-codecs.md) | 简体中文

[← 快速入门](01-getting-started.md) · [文档中心](../README.zh-CN.md) · [下一章：消息通信与流式传输 →](03-messaging-and-streaming.md)

本章讲解如何定义实体类型、分片哈希、实体生命周期控制以及如何选择合适的消息编解码器（`MessageCodec`）。

## 定义 `EntityTypeKey`

`EntityTypeKey[Msg]` 将唯一的类型名、`MessageCodec[Msg]` 与可选的分片哈希函数绑定在一起：

```go
// 默认：32 位 FNV-1a 哈希
var GuildKey = shard.NewEntityTypeKey("guild", guildCodec)

// 可选：使用 JVM String.hashCode() 兼容算法，便于 Go/Scala 混合集群互通
var LegacyKey = shard.NewEntityTypeKey(
	"legacy-guild",
	guildCodec,
	shard.WithShardIDFunc[Msg](shard.JavaStringShardID),
)
```

> **提示：** 同一 `Role` 下的所有 Pod 必须注册完全一致的实体类型名、编解码器配置与分片哈希函数，否则路由与反序列化将不一致。

## 实体生命周期与 `BehaviorFunc`

当一条消息到达当前尚未运行的 `entityID` 时：

1. 若配置了 `EntityOptions.LoadEntity`，会先调用它判断是否允许激活该实体；若返回 `false`，消息将被丢弃并返回 `ErrMessageDiscarded`（`*MessageDiscardedError`）。
2. 调用一次 `BehaviorFunc(ctx, entityID)` 创建 `EntityHandler[Msg]` 与可选的 `cleanup func(context.Context) error` 清理钩子。
3. 实体持续从邮箱消费消息，直到遇到以下任一情况停止：
   - **空闲钝化**：在 `Config.PassivateIdleEntityAfter`（默认 `1m`）内无任何活动，可通过 `EntityOptions.PassivateIdleAfter` 按类型覆盖。
   - **分片卸载**：`ShardManager` 将所属分片迁移至其他 Pod。
   - **优雅退出**：调用 `sharding.Close(ctx)`。
4. 在释放实体前会执行 `cleanup` 钩子（受 `Config.EntityTerminationTimeout` 限制，默认 `3s`）。

### 使用 `EntityOptions` 注册实体

使用 `shard.RegisterEntity`（传入可选的 `EntityOptions[Msg]`）可自定义邮箱容量、并发度、加载准入与拦截器：

```go
unreg, err := shard.RegisterEntity(
	sharding,
	guild.TypeKey,
	guild.Behavior,
	shard.EntityOptions[guild.Msg]{
		MailboxCapacity: 1024, // 默认 DefaultMailboxCapacity (4096)；传入 UnboundedMailbox 表示无界邮箱
		Concurrency:     1,    // 1 表示串行 Actor 邮箱；>1 允许同一实体并发处理多条消息
		LoadEntity: func(msg guild.Msg) bool {
			// 懒加载准入控制（例如只读消息不激活未运行实体）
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

### 邮箱容量与背压

- 当 `MailboxCapacity` 为 `0` 时，自动使用 `DefaultMailboxCapacity`（`4096`）。
- 显式传入 `shard.UnboundedMailbox`（`math.MaxInt`）可启用无界队列（需谨慎使用以防内存无上限增长）。
- 当有界邮箱已满时，调用方会收到 `ErrMailboxFull`（`*MailboxFullError`）。

### 并发安全

- `Concurrency: 1`（默认）时，由单个 goroutine 串行调用 `Handle`，实体内部状态无需加锁。
- 当 `Concurrency > 1`（或某条消息实现了 `ConcurrentMessage` 且返回 `true`）时，多次 `Handle` 可能并发执行，必须自行保护共享状态。

## 编解码器（`MessageCodec`）选型

每个 `EntityTypeKey` 和 `TopicTypeKey` 都需要一个 `MessageCodec[Msg]` 来序列化消息、响应、业务错误与流元素。`shard` 内置三种实现：

| 编解码器 | 适用场景 | 错误保留能力 |
|---|---|---|
| `JSONCodec[Msg]` | 可读性强、纯 Go 服务与快速原型开发 | 通过 `RegisterError` 注册的错误类型可在跨 Pod 调用中保留，支持 `errors.As`。 |
| `ProtoCodec[Msg]` | 高吞吐、需要强 schema 与版本演进的 Protobuf 服务 | 使用 Protobuf 线协议，支持类型化消息封装。 |
| `UniformCodec[Msg]` | 接入已有二进制序列化库（MsgPack、CBOR、Gob 等） | 取决于传入的编码/解码函数。 |

### `JSONCodec`

使用稳定的字符串标签注册所有具体消息、响应、流元素与业务错误类型：

```go
c := shard.NewJSONCodec[Msg]()
shard.RegisterType[Msg, Join](c, "join")
shard.RegisterType[Msg, []string](c, "members")
shard.RegisterType[Msg, string](c, "member")
shard.RegisterError[Msg, *GuildFullError](c, "guild_full")
```

未注册的普通业务错误仍可安全跨节点传递：`JSONCodec.EncodeError` 会回退为纯错误消息字符串。

### `ProtoCodec`

`ProtoCodec[Msg]` 直接封装 `proto.Message`，避免 JSON 反射开销。完整用法可参考 `pkg/shard/proto_codec.go` 与 `pkg/shard/proto_codec_test.go`。

### `UniformCodec`

当消息、响应、错误与流元素共用同一组编码/解码函数时：

```go
codec := shard.UniformCodec[MyMsg](myMarshal, myUnmarshal)
```

## 自定义分片哈希

`ShardIDFunc` 将 `(entityID, numberOfShards)` 映射为从 **1 开始**的 `ShardID`（`1..numberOfShards`）。若返回值超出该范围，发送时会返回 `ErrInvalidShardID`（`*InvalidShardIDError`）。
