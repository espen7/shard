# 03. 消息通信与流式传输

[English](../en/03-messaging-and-streaming.md) | 简体中文

[← 实体与编解码器](02-entities-and-codecs.md) · [文档中心](../README.zh-CN.md) · [下一章：广播主题、集群单例与拦截器 →](04-topics-singletons-interceptors.md)

`shard.EntityRef[Msg]` 是与指定实体通信的轻量值类型句柄。它根据本地缓存的分片路由表查找目标 Pod，经由 `Pods`（集群环境下为 gRPC）转发请求，并在分片迁移期间自动透明重试。

```go
ref := shard.EntityRefFor(sharding, guild.TypeKey, "guild-1")
```

## 请求 / 响应（`Ask`）

`Ask` 发送消息并等待强类型响应：

```go
members, err := shard.Ask[guild.Msg, []string](ctx, ref, guild.Join{UserID: "alice"})
if err != nil {
	var fullErr *guild.GuildFullError
	switch {
	case errors.As(err, &fullErr):
		// 实体返回的强类型业务错误
	case shard.IsClusterError(err):
		// 集群或传输层错误（如 ErrAskTimeout、ErrMailboxFull、ErrPodUnavailable）
	default:
		// 实体返回的未注册普通错误
	}
}
```

默认情况下，除非 `ctx` 已设置了更早的截止时间，否则 `Ask` 会应用 `Config.AskTimeout`（默认 `10s`）。设为 `shard.NoAskTimeout`（或调用 `ref.WithTimeout(shard.NoAskTimeout)`）可禁用默认超时。

## 发后即忘（`Tell` 与 `TellAck`）

`Tell` 通过常驻 `SendBatch` 流异步发送，不等待远端入队确认：

```go
err := ref.Tell(ctx, guild.Leave{UserID: "alice"})
```

`TellAck` 在目标 Pod 将消息写入实体邮箱后即返回（不等待 `Handle` 执行完成）：

```go
err := ref.TellAck(ctx, guild.Leave{UserID: "alice"})
```

## 服务端流（`AskStream`）

在 `EntityHandler` 中返回 `shard.Streamed[Out]` 即可向调用方持续推送流元素。调用 `emit` 会自带背压阻塞，并在消费端取消或实体关闭时返回错误。

**实体端：**

```go
case StreamMembers:
	snapshot := slices.Clone(members)
	return shard.Streamed[string]{
		Run: func(ctx context.Context, emit func(string) error) error {
			for _, member := range snapshot {
				if err := emit(member); err != nil {
					return err
				}
			}
			return nil
		},
	}, nil
```

**调用端：**

通过 Go 的 `iter.Seq2` 迭代器 `stream.All(ctx)` 消费返回的 `*shard.Stream[T]`：

```go
stream, err := shard.AskStream[guild.Msg, string](ctx, ref, guild.StreamMembers{})
if err != nil {
	return err
}
defer stream.Close()

for member, iterErr := range stream.All(ctx) {
	if iterErr != nil {
		// 可通过 errors.Is(iterErr, shard.ErrStreamCancelled) 判断是否因再均衡/节点失联中断
		return iterErr
	}
	fmt.Println(member)
}
```

## 客户端流（`TellStream`）

使用 `ref.TellStream` 向实体持续推送一条消息流：

```go
events := shard.StreamFromSlice([]guild.Msg{
	guild.Join{UserID: "alice"},
	guild.Join{UserID: "bob"},
})
err := ref.TellStream(ctx, events)
```

也可以使用 `shard.NewStream[T](bufferSize)` 创建自定义生产者，通过返回的 writer 写入元素，并在结束时调用 `CloseWithError(nil)` 或传入错误关闭。

## 双向流（`AskDuplex`）

在实体端返回 `shard.Duplex[In, Out]` 即可同时消费输入流 `*shard.Stream[In]` 并输出 `Out` 元素：

**实体端：**

```go
case OpenChat:
	return shard.Duplex[ChatIn, ChatOut]{
		Run: func(ctx context.Context, in *shard.Stream[ChatIn], emit func(ChatOut) error) error {
			for msg, err := range in.All(ctx) {
				if err != nil {
					return err
				}
				if err := emit(ChatOut{Text: "echo: " + msg.Text}); err != nil {
					return err
				}
			}
			return nil
		},
	}, nil
```

**调用端：**

```go
out, err := shard.AskDuplex[ChatMsg, ChatIn, ChatOut](ctx, ref, OpenChat{}, inStream)
if err != nil {
	return err
}
defer out.Close()
```

## 断线自动续传流

在分片再均衡或节点故障时，进行中的流会返回 `ErrStreamCancelled`（`*StreamCancelledError`）。对于基于游标的订阅场景，`AskStreamAutoRestart` 与 `AskDuplexAutoRestart` 会在中断后自动携带最新游标重建流：

```go
resumed := shard.AskStreamAutoRestart[MyMsg, int64, Event](
	ctx, ref, 0,
	func(cursor int64) MyMsg { return ReadFrom{Offset: cursor} },
	func(_ int64, ev Event) int64 { return ev.Offset },
)
defer resumed.Close()

for ev, err := range resumed.All(ctx) {
	if err != nil {
		return err // 非取消错误或 ctx 主动取消
	}
	process(ev)
}
```

双向流自动续传可使用 `shard.AskDuplexAutoRestart`。

## 通信 API 速查表

| 模式 | 实体返回值 | 调用方 API |
|---|---|---|
| 请求 / 响应 | `(reply, err)` | `shard.Ask[Msg, Reply](ctx, ref, msg)` |
| 发后即忘（无 ACK） | `(nil, err)` | `ref.Tell(ctx, msg)` |
| 带入队确认 Tell | `(nil, err)` | `ref.TellAck(ctx, msg)` |
| 服务端流 | `shard.Streamed[Out]` | `shard.AskStream[Msg, Out](ctx, ref, msg)` |
| 客户端流 | 逐条处理 | `ref.TellStream(ctx, stream)` |
| 双向流 | `shard.Duplex[In, Out]` | `shard.AskDuplex[Msg, In, Out](ctx, ref, initMsg, inStream)` |
| 自动续传流 | `shard.Streamed[Out]` | `shard.AskStreamAutoRestart(...)` |
| 自动续传双向流 | `shard.Duplex[In, Out]` | `shard.AskDuplexAutoRestart(...)` |
