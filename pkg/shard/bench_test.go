package shard_test

import (
	"context"
	"testing"

	"github.com/espen7/shard/pkg/shard"
)

func BenchmarkEntityRefAskLocal(b *testing.B) {
	benchmarkEntityRefAsk(b, false)
}

func BenchmarkEntityRefAskSimulateRemote(b *testing.B) {
	benchmarkEntityRefAsk(b, true)
}

func benchmarkEntityRefAsk(b *testing.B, simulateRemote bool) {
	ctx := context.Background()
	storage := shard.NewMemoryStorage()
	defer storage.Close()

	cfg := shard.DefaultConfig()
	cfg.SimulateRemotePods = simulateRemote
	s, err := shard.NewLocalSharding(ctx, cfg, storage)
	if err != nil {
		b.Fatalf("NewLocalSharding: %v", err)
	}
	defer func() { _ = s.Close(ctx) }()

	counterKey := shard.NewEntityTypeKey("bench", newCounterCodec())
	unreg, err := shard.RegisterEntity(s, counterKey, func(_ context.Context, _ string) (shard.EntityHandler[counterMsg], func(context.Context) error, error) {
		var count int
		return shard.EntityHandlerFunc[counterMsg](func(_ context.Context, msg counterMsg) (any, error) {
			if m, ok := msg.(incMsg); ok {
				count += m.Delta
			}
			return count, nil
		}), nil, nil
	})
	if err != nil {
		b.Fatalf("RegisterEntity: %v", err)
	}
	defer unreg()

	ref := shard.EntityRefFor(s, counterKey, "bench-1")
	// Warm up entity.
	if _, err := shard.Ask[counterMsg, int](ctx, ref, incMsg{Delta: 1}); err != nil {
		b.Fatalf("warmup failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := shard.Ask[counterMsg, int](ctx, ref, incMsg{Delta: 1}); err != nil {
			b.Fatalf("Ask failed: %v", err)
		}
	}
}
