package shard_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/espen7/shard/pkg/shard"
)

type exMsg interface {
	isExMsg()
}

type exAdd struct{ Delta int }
type exGet struct{}
type exCount struct{ To int }
type exEcho struct{}
type exFail struct{}

func (exAdd) isExMsg()   {}
func (exGet) isExMsg()   {}
func (exCount) isExMsg() {}
func (exEcho) isExMsg()  {}
func (exFail) isExMsg()  {}

type exLimitError struct{ Max int }

func (e *exLimitError) Error() string {
	return fmt.Sprintf("limit %d exceeded", e.Max)
}

func newExCodec() *shard.JSONCodec[exMsg] {
	c := shard.NewJSONCodec[exMsg]()
	shard.RegisterType[exMsg, exAdd](c, "add")
	shard.RegisterType[exMsg, exGet](c, "get")
	shard.RegisterType[exMsg, exCount](c, "count")
	shard.RegisterType[exMsg, exEcho](c, "echo")
	shard.RegisterType[exMsg, exFail](c, "fail")
	shard.RegisterType[exMsg, int](c, "int")
	shard.RegisterType[exMsg, string](c, "string")
	shard.RegisterError[exMsg, *exLimitError](c, "limit")
	return c
}

func newExLocalSharding(ctx context.Context) (*shard.Sharding, func()) {
	cfg := shard.DefaultConfig()
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	s, err := shard.NewLocalSharding(ctx, cfg, nil)
	if err != nil {
		panic(err)
	}
	return s, func() { _ = s.Close(context.Background()) }
}

func newExCounterKey() *shard.EntityTypeKey[exMsg] {
	return shard.NewEntityTypeKey("ex-counter", newExCodec())
}

func exCounterBehavior(_ context.Context, _ string) (shard.EntityHandler[exMsg], func(context.Context) error, error) {
	var total int
	return shard.EntityHandlerFunc[exMsg](func(_ context.Context, msg exMsg) (any, error) {
		switch m := msg.(type) {
		case exAdd:
			total += m.Delta
			return total, nil
		case exGet:
			return total, nil
		case exFail:
			return nil, &exLimitError{Max: 100}
		case exCount:
			return shard.Streamed[int]{
				Run: func(_ context.Context, emit func(int) error) error {
					for i := 1; i <= m.To; i++ {
						if err := emit(i); err != nil {
							return err
						}
					}
					return nil
				},
			}, nil
		case exEcho:
			return shard.Duplex[string, string]{
				Run: func(ctx context.Context, in *shard.Stream[string], emit func(string) error) error {
					for v, err := range in.All(ctx) {
						if err != nil {
							return err
						}
						if err := emit(strings.ToUpper(v)); err != nil {
							return err
						}
					}
					return nil
				},
			}, nil
		default:
			return nil, nil
		}
	}), nil, nil
}

func Example() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	key := newExCounterKey()
	unreg, err := shard.RegisterEntity(s, key, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, key, "orders")
	_ = ref.Tell(ctx, exAdd{Delta: 2})
	_ = ref.TellAck(ctx, exAdd{Delta: 3})
	total, err := shard.Ask[exMsg, int](ctx, ref, exGet{})
	if err != nil {
		panic(err)
	}
	fmt.Println("total:", total)
	// Output:
	// total: 5
}

func ExampleAsk() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	key := newExCounterKey()
	unreg, err := shard.RegisterEntity(s, key, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, key, "acct-1")
	val, err := shard.Ask[exMsg, int](ctx, ref, exAdd{Delta: 10})
	fmt.Println(val, err)

	_, err = shard.Ask[exMsg, int](ctx, ref, exFail{})
	var limitErr *exLimitError
	fmt.Println("business:", errors.As(err, &limitErr), "cluster:", shard.IsClusterError(err))
	// Output:
	// 10 <nil>
	// business: true cluster: false
}

func ExampleAskStream() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	key := newExCounterKey()
	unreg, err := shard.RegisterEntity(s, key, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, key, "stream-1")
	stream, err := shard.AskStream[exMsg, int](ctx, ref, exCount{To: 3})
	if err != nil {
		panic(err)
	}
	defer func() { _ = stream.Close() }()

	for v, iterErr := range stream.All(ctx) {
		if iterErr != nil {
			panic(iterErr)
		}
		fmt.Println(v)
	}
	// Output:
	// 1
	// 2
	// 3
}

func ExampleAskDuplex() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	key := newExCounterKey()
	unreg, err := shard.RegisterEntity(s, key, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, key, "duplex-1")
	in := shard.StreamFromSlice([]string{"go", "shard"})
	out, err := shard.AskDuplex[exMsg, string, string](ctx, ref, exEcho{}, in)
	if err != nil {
		panic(err)
	}
	defer func() { _ = out.Close() }()

	for v, iterErr := range out.All(ctx) {
		if iterErr != nil {
			panic(iterErr)
		}
		fmt.Println(v)
	}
	// Output:
	// GO
	// SHARD
}

func ExampleEntityRef_TellStream() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	key := newExCounterKey()
	unreg, err := shard.RegisterEntity(s, key, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, key, "batch-1")
	batch := shard.StreamFromSlice([]exMsg{exAdd{Delta: 1}, exAdd{Delta: 2}, exAdd{Delta: 4}})
	if err := ref.TellStream(ctx, batch); err != nil {
		panic(err)
	}
	total, err := shard.Ask[exMsg, int](ctx, ref, exGet{})
	if err != nil {
		panic(err)
	}
	fmt.Println("sum:", total)
	// Output:
	// sum: 7
}

func ExampleNewBroadcaster() {
	ctx := context.Background()
	s, closeSharding := newExLocalSharding(ctx)
	defer closeSharding()

	topicKey := shard.NewTopicTypeKey("ex-topic", newExCodec())
	unreg, err := shard.RegisterTopic(s, topicKey, exCounterBehavior)
	if err != nil {
		panic(err)
	}
	defer unreg()

	bc := shard.NewBroadcaster(s, topicKey)
	bc.BroadcastTellAck(ctx, "news", exAdd{Delta: 5})
	results := shard.Broadcast[exMsg, int](ctx, bc, "news", exGet{})
	for _, res := range results {
		fmt.Println(res.Value, res.Err)
	}
	// Output:
	// 5 <nil>
}
