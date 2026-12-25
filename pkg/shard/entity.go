package shard

import (
	"context"
	"errors"
	"fmt"
	"io"
)

// Recipient identifies an entity or topic type and its shard partitioning function.
type Recipient interface {
	Name() string
	ShardID(entityID string, numberOfShards int) ShardID
	IsTopic() bool
}

// EntityOption configures an EntityTypeKey or TopicTypeKey.
type EntityOption[Msg any] func(*entityTypeConfig)

type entityTypeConfig struct {
	shardFunc ShardIDFunc
}

// WithShardIDFunc overrides the default FNV-1a shard hashing function for an EntityTypeKey or TopicTypeKey.
func WithShardIDFunc[Msg any](fn ShardIDFunc) EntityOption[Msg] {
	return func(cfg *entityTypeConfig) {
		if fn != nil {
			cfg.shardFunc = fn
		}
	}
}

// EntityTypeKey describes a sharded entity type with message type Msg.
type EntityTypeKey[Msg any] struct {
	name      string
	codec     MessageCodec[Msg]
	shardFunc ShardIDFunc
}

// NewEntityTypeKey creates an EntityTypeKey bound to a unique name and MessageCodec.
func NewEntityTypeKey[Msg any](name string, codec MessageCodec[Msg], opts ...EntityOption[Msg]) *EntityTypeKey[Msg] {
	cfg := entityTypeConfig{shardFunc: FNV1aShardID}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &EntityTypeKey[Msg]{
		name:      name,
		codec:     codec,
		shardFunc: cfg.shardFunc,
	}
}

// Name returns the unique entity type name.
func (e *EntityTypeKey[Msg]) Name() string { return e.name }

// ShardID computes the 1-based shard ID for entityID using this type's hash function.
func (e *EntityTypeKey[Msg]) ShardID(entityID string, numberOfShards int) ShardID {
	return e.shardFunc(entityID, numberOfShards)
}

// IsTopic reports false because EntityTypeKey represents a sharded entity.
func (e *EntityTypeKey[Msg]) IsTopic() bool { return false }

// Codec returns the MessageCodec associated with this EntityTypeKey.
func (e *EntityTypeKey[Msg]) Codec() MessageCodec[Msg] { return e.codec }

// TopicTypeKey describes a broadcast topic type hosted on every pod.
type TopicTypeKey[Msg any] struct {
	name      string
	codec     MessageCodec[Msg]
	shardFunc ShardIDFunc
}

// NewTopicTypeKey creates a TopicTypeKey bound to a unique name and MessageCodec.
func NewTopicTypeKey[Msg any](name string, codec MessageCodec[Msg], opts ...EntityOption[Msg]) *TopicTypeKey[Msg] {
	cfg := entityTypeConfig{shardFunc: FNV1aShardID}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &TopicTypeKey[Msg]{
		name:      name,
		codec:     codec,
		shardFunc: cfg.shardFunc,
	}
}

// Name returns the unique topic type name.
func (t *TopicTypeKey[Msg]) Name() string { return t.name }

// ShardID computes the 1-based shard ID for entityID using this type's hash function.
func (t *TopicTypeKey[Msg]) ShardID(entityID string, numberOfShards int) ShardID {
	return t.shardFunc(entityID, numberOfShards)
}

// IsTopic reports true because TopicTypeKey represents a broadcast topic.
func (t *TopicTypeKey[Msg]) IsTopic() bool { return true }

// Codec returns the MessageCodec associated with this TopicTypeKey.
func (t *TopicTypeKey[Msg]) Codec() MessageCodec[Msg] { return t.codec }

type recipientType[Msg any] interface {
	Recipient
	Codec() MessageCodec[Msg]
}

// ConcurrentMessage can be implemented by message types that bypass the entity's Concurrency limit.
type ConcurrentMessage interface {
	IsConcurrent() bool
}

// UninterruptibleMessage can be implemented by message types that must finish even if the sender cancels.
type UninterruptibleMessage interface {
	IsUninterruptible() bool
}

func isConcurrentMessage(msg any) bool {
	if c, ok := msg.(ConcurrentMessage); ok {
		return c.IsConcurrent()
	}
	return false
}

func isUninterruptibleMessage(msg any) bool {
	if u, ok := msg.(UninterruptibleMessage); ok {
		return u.IsUninterruptible()
	}
	return false
}

// EntityHandler processes messages for a single entity or topic instance.
type EntityHandler[Msg any] interface {
	Handle(ctx context.Context, msg Msg) (any, error)
}

// EntityHandlerFunc adapts a function to EntityHandler[Msg].
type EntityHandlerFunc[Msg any] func(ctx context.Context, msg Msg) (any, error)

// Handle delegates to f.
func (f EntityHandlerFunc[Msg]) Handle(ctx context.Context, msg Msg) (any, error) {
	return f(ctx, msg)
}

// BehaviorFunc initializes an entity instance for entityID and returns its handler and optional cleanup hook.
type BehaviorFunc[Msg any] func(ctx context.Context, entityID string) (
	handler EntityHandler[Msg],
	cleanup func(context.Context) error,
	err error,
)

// EntityInterceptor wraps entity lifetimes and individual message executions.
type EntityInterceptor[Msg any] struct {
	AroundEntity  func(ctx context.Context, recipient Recipient, entityID string, next func(context.Context) error) error
	AroundMessage func(ctx context.Context, recipient Recipient, entityID string, msg Msg, next func(context.Context) (any, error)) (any, error)
}

// ChainInterceptors composes an outer global interceptor with an inner per-entity interceptor.
func ChainInterceptors[Msg any](outer EntityInterceptor[any], inner EntityInterceptor[Msg]) EntityInterceptor[Msg] {
	return EntityInterceptor[Msg]{
		AroundEntity: func(ctx context.Context, recipient Recipient, entityID string, next func(context.Context) error) error {
			runInner := next
			if inner.AroundEntity != nil {
				runInner = func(c context.Context) error {
					return inner.AroundEntity(c, recipient, entityID, next)
				}
			}
			if outer.AroundEntity != nil {
				return outer.AroundEntity(ctx, recipient, entityID, runInner)
			}
			return runInner(ctx)
		},
		AroundMessage: func(ctx context.Context, recipient Recipient, entityID string, msg Msg, next func(context.Context) (any, error)) (any, error) {
			runInner := next
			if inner.AroundMessage != nil {
				runInner = func(c context.Context) (any, error) {
					return inner.AroundMessage(c, recipient, entityID, msg, next)
				}
			}
			if outer.AroundMessage != nil {
				return outer.AroundMessage(ctx, recipient, entityID, msg, runInner)
			}
			return runInner(ctx)
		},
	}
}

type streamResponder interface {
	usesInput() bool
	runUntyped(ctx context.Context, in *Stream[any], emit func(any) error) error
}

// Streamed is returned by an EntityHandler when a message produces a stream of Out values.
// Calling emit blocks for backpressure and returns an error if the consumer or entity closes.
type Streamed[Out any] struct {
	Run func(ctx context.Context, emit func(Out) error) error
}

func (s Streamed[Out]) usesInput() bool { return false }

func (s Streamed[Out]) runUntyped(ctx context.Context, _ *Stream[any], emit func(any) error) error {
	if s.Run == nil {
		return nil
	}
	return s.Run(ctx, func(v Out) error {
		return emit(v)
	})
}

// Duplex is returned by an EntityHandler for bidirectional streaming (receiving In and emitting Out).
type Duplex[In, Out any] struct {
	Run func(ctx context.Context, in *Stream[In], emit func(Out) error) error
}

func (d Duplex[In, Out]) usesInput() bool { return true }

func (d Duplex[In, Out]) runUntyped(ctx context.Context, rawIn *Stream[any], emit func(any) error) error {
	if d.Run == nil {
		return nil
	}
	typedIn, writer := NewStream[In](16)
	bridgeCtx, cancelBridge := context.WithCancel(ctx)
	defer cancelBridge()

	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		for {
			v, err := rawIn.Next(bridgeCtx)
			if err != nil {
				if errors.Is(err, io.EOF) {
					writer.CloseWithError(nil)
				} else {
					writer.CloseWithError(err)
				}
				return
			}
			inVal, ok := v.(In)
			if !ok {
				var zero In
				writer.CloseWithError(&SerializationError{
					Action: "cast stream input",
					Err:    fmt.Errorf("unexpected type %T, expected %T", v, zero),
				})
				return
			}
			if sendErr := writer.Send(bridgeCtx, inVal); sendErr != nil {
				writer.CloseWithError(sendErr)
				return
			}
		}
	}()

	err := d.Run(ctx, typedIn, func(v Out) error {
		return emit(v)
	})
	// Stop the input bridge goroutine before returning so no goroutine outlives runUntyped.
	cancelBridge()
	_ = rawIn.Close()
	_ = typedIn.Close()
	<-doneCh
	return err
}
