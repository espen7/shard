# 03. Messaging and Streaming

English | [简体中文](../zh-CN/03-messaging-and-streaming.md)

[← Entities and Codecs](02-entities-and-codecs.md) · [Documentation Index](../README.md) · [Next: Topics, Singletons, and Interceptors →](04-topics-singletons-interceptors.md)

`shard.EntityRef[Msg]` is the lightweight value handle for talking to a specific entity. It resolves the target pod from the local assignment table, forwards messages over `Pods` (gRPC in multi-pod clusters), and retries transparently when a shard is in flight.

```go
ref := shard.EntityRefFor(sharding, guild.TypeKey, "guild-1")
```

## Request / Response (`Ask`)

`Ask` delivers a message and waits for a typed reply:

```go
members, err := shard.Ask[guild.Msg, []string](ctx, ref, guild.Join{UserID: "alice"})
if err != nil {
	var fullErr *guild.GuildFullError
	switch {
	case errors.As(err, &fullErr):
		// Typed business error returned by the entity
	case shard.IsClusterError(err):
		// Cluster/transport error (e.g., ErrAskTimeout, ErrMailboxFull, ErrPodUnavailable)
	default:
		// Unregistered plain error returned by the entity
	}
}
```

By default, `Ask` applies `Config.AskTimeout` (`10s`) unless `ctx` already has an earlier deadline. Set `AskTimeout: shard.NoAskTimeout` (or call `ref.WithTimeout(shard.NoAskTimeout)`) to disable the default timeout.

## Fire-and-Forget (`Tell` and `TellAck`)

`Tell` sends asynchronously over the persistent `SendBatch` stream without waiting for a remote enqueue acknowledgement:

```go
err := ref.Tell(ctx, guild.Leave{UserID: "alice"})
```

`TellAck` returns once the target pod accepts the message into the entity's mailbox (without waiting for `Handle` to finish):

```go
err := ref.TellAck(ctx, guild.Leave{UserID: "alice"})
```

## Server Streaming (`AskStream`)

Return `shard.Streamed[Out]` from an `EntityHandler` to stream values back to the caller. Calling `emit` blocks for backpressure and returns an error if the consumer cancels or the entity shuts down.

**Entity side:**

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

**Caller side:**

Consume the returned `*shard.Stream[T]` with Go's `iter.Seq2` helper `stream.All(ctx)`:

```go
stream, err := shard.AskStream[guild.Msg, string](ctx, ref, guild.StreamMembers{})
if err != nil {
	return err
}
defer stream.Close()

for member, iterErr := range stream.All(ctx) {
	if iterErr != nil {
		// Check errors.Is(iterErr, shard.ErrStreamCancelled) for rebalance/pod loss
		return iterErr
	}
	fmt.Println(member)
}
```

## Client Streaming (`TellStream`)

Push a stream of messages into an entity using `ref.TellStream`:

```go
events := shard.StreamFromSlice([]guild.Msg{
	guild.Join{UserID: "alice"},
	guild.Join{UserID: "bob"},
})
err := ref.TellStream(ctx, events)
```

You can also create custom producers with `shard.NewStream[T](bufferSize)` and write items via the returned writer, closing it with `CloseWithError(nil)` on EOF or an error on failure.

## Bidirectional Streaming (`AskDuplex`)

Return `shard.Duplex[In, Out]` from the entity handler to both consume an incoming `*shard.Stream[In]` and emit outgoing `Out` values concurrently:

**Entity side:**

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

**Caller side:**

```go
out, err := shard.AskDuplex[ChatMsg, ChatIn, ChatOut](ctx, ref, OpenChat{}, inStream)
if err != nil {
	return err
}
defer out.Close()
```

## Auto-Restarting Streams

During a rebalance or pod failure, active streams terminate with `ErrStreamCancelled` (`*StreamCancelledError`). For cursor-based subscriptions, `AskStreamAutoRestart` and `AskDuplexAutoRestart` automatically reopen the stream from the last observed cursor:

```go
resumed := shard.AskStreamAutoRestart[MyMsg, int64, Event](
	ctx, ref, 0,
	func(cursor int64) MyMsg { return ReadFrom{Offset: cursor} },
	func(_ int64, ev Event) int64 { return ev.Offset },
)
defer resumed.Close()

for ev, err := range resumed.All(ctx) {
	if err != nil {
		return err // non-cancelled error or ctx cancellation
	}
	process(ev)
}
```

Use `shard.AskDuplexAutoRestart` when you need the same automatic recovery behavior for bidirectional streams.

## Summary of Messaging APIs

| Pattern | Entity Return | Caller API |
|---|---|---|
| Request / Response | `(reply, err)` | `shard.Ask[Msg, Reply](ctx, ref, msg)` |
| Fire-and-Forget (no ACK) | `(nil, err)` | `ref.Tell(ctx, msg)` |
| Enqueue-ACK Tell | `(nil, err)` | `ref.TellAck(ctx, msg)` |
| Server Stream | `shard.Streamed[Out]` | `shard.AskStream[Msg, Out](ctx, ref, msg)` |
| Client Stream | handled per item | `ref.TellStream(ctx, stream)` |
| Duplex Stream | `shard.Duplex[In, Out]` | `shard.AskDuplex[Msg, In, Out](ctx, ref, initMsg, inStream)` |
| Auto-Restart Stream | `shard.Streamed[Out]` | `shard.AskStreamAutoRestart(...)` |
| Auto-Restart Duplex | `shard.Duplex[In, Out]` | `shard.AskDuplexAutoRestart(...)` |
