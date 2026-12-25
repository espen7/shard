package grpc_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

const benchShardCount = 64

func setupGrpcBench(b *testing.B, entityCount int, grpcCfg shardgrpc.Config) []shard.EntityRef[rpcMsg] {
	b.Helper()
	ctx := context.Background()
	quietLogger := slog.New(slog.NewTextHandler(io.Discard, nil))

	entityKey := shard.NewEntityTypeKey("bench-rpc", newRPCCodec())
	storage := shard.NewMemoryStorage()
	b.Cleanup(storage.Close)

	grpcPods := shardgrpc.NewPods(grpcCfg)
	b.Cleanup(func() { _ = grpcPods.Close() })

	mgrLis, mgrAddr := listenTCP(b)
	mgrCfg := manager.DefaultConfig()
	mgrCfg.NumberOfShards = func(shard.Role) int { return benchShardCount }
	mgrCfg.PodHealthCheckInterval = time.Hour
	mgrCfg.Logger = quietLogger
	mgr, err := manager.Start(ctx, mgrCfg, storage, grpcPods, shard.PingPodsHealth{Pods: grpcPods})
	if err != nil {
		b.Fatalf("manager.Start: %v", err)
	}
	b.Cleanup(func() { _ = mgr.Close(ctx) })

	mgrSrv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	mgrDone := make(chan struct{})
	go func() {
		defer close(mgrDone)
		_ = mgrSrv.Serve(mgrLis)
	}()
	b.Cleanup(func() {
		mgrSrv.GracefulStop(ctx)
		<-mgrDone
	})

	podLis, podAddr := listenTCP(b)
	mgrClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", 5*time.Second, grpcCfg)
	if err != nil {
		b.Fatalf("NewManagerClient: %v", err)
	}
	b.Cleanup(func() { _ = mgrClient.Close() })

	podCfg := shard.DefaultConfig()
	podCfg.SelfHost = podAddr.Host
	podCfg.ShardingPort = podAddr.Port
	podCfg.NumberOfShards = benchShardCount
	podCfg.Logger = quietLogger
	sharding, err := shard.New(ctx, podCfg, storage, grpcPods, mgrClient)
	if err != nil {
		b.Fatalf("shard.New: %v", err)
	}
	b.Cleanup(func() { _ = sharding.Close(ctx) })

	opt := shard.DefaultEntityOptions[rpcMsg]()
	opt.MailboxCapacity = shard.UnboundedMailbox
	unreg, err := shard.RegisterEntity(sharding, entityKey, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok {
				return m.Text, nil
			}
			return "", nil
		}), nil, nil
	}, opt)
	if err != nil {
		b.Fatalf("RegisterEntity: %v", err)
	}
	b.Cleanup(unreg)

	podSrv := shardgrpc.NewShardingServer(sharding, grpcCfg)
	podDone := make(chan struct{})
	go func() {
		defer close(podDone)
		_ = podSrv.Serve(podLis)
	}()
	b.Cleanup(func() {
		podSrv.GracefulStop(ctx)
		<-podDone
	})

	if err := sharding.Register(ctx); err != nil {
		b.Fatalf("Register: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(sharding.ThisPodAssignments()) < benchShardCount {
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(sharding.ThisPodAssignments()); got < benchShardCount {
		b.Fatalf("timed out waiting for shard assignments: got %d, want %d", got, benchShardCount)
	}

	callerCfg := podCfg
	callerCfg.ShardingPort = podAddr.Port + 1
	if callerCfg.ShardingPort > 65535 {
		callerCfg.ShardingPort = podAddr.Port - 1
	}
	caller, err := shard.New(ctx, callerCfg, storage, grpcPods, mgrClient)
	if err != nil {
		b.Fatalf("caller shard.New: %v", err)
	}
	b.Cleanup(func() { _ = caller.Close(ctx) })

	refs := make([]shard.EntityRef[rpcMsg], entityCount)
	for i := range entityCount {
		id := fmt.Sprintf("bench-%d", i)
		ref := shard.EntityRefFor(caller, entityKey, id)
		refs[i] = ref
		if _, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "ok"}); err != nil {
			b.Fatalf("warmup %s: %v", id, err)
		}
	}
	return refs
}

func BenchmarkGrpcAsk(b *testing.B) {
	ctx := context.Background()
	ref := setupGrpcBench(b, 1, shardgrpc.DefaultConfig())[0]

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "ok"}); err != nil {
			b.Fatalf("Ask failed: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcTellAck(b *testing.B) {
	ctx := context.Background()
	ref := setupGrpcBench(b, 1, shardgrpc.DefaultConfig())[0]

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := ref.TellAck(ctx, echoReq{Text: "ok"}); err != nil {
			b.Fatalf("TellAck failed: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcTell(b *testing.B) {
	ctx := context.Background()
	ref := setupGrpcBench(b, 1, shardgrpc.DefaultConfig())[0]

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := ref.Tell(ctx, echoReq{Text: "ok"}); err != nil {
			b.Fatalf("Tell failed: %v", err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcAskParallel(b *testing.B) {
	ctx := context.Background()
	refs := setupGrpcBench(b, benchShardCount, shardgrpc.DefaultConfig())
	n := uint64(len(refs))
	var counter atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ref := refs[(counter.Add(1)-1)%n]
			if _, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("Ask failed: %v", err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcTellAckParallel(b *testing.B) {
	ctx := context.Background()
	refs := setupGrpcBench(b, benchShardCount, shardgrpc.DefaultConfig())
	n := uint64(len(refs))
	var counter atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ref := refs[(counter.Add(1)-1)%n]
			if err := ref.TellAck(ctx, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("TellAck failed: %v", err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcTellParallel(b *testing.B) {
	ctx := context.Background()
	refs := setupGrpcBench(b, benchShardCount, shardgrpc.DefaultConfig())
	n := uint64(len(refs))
	var counter atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ref := refs[(counter.Add(1)-1)%n]
			if err := ref.Tell(ctx, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("Tell failed: %v", err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcUnaryAskParallel(b *testing.B) {
	ctx := context.Background()
	cfg := shardgrpc.DefaultConfig()
	cfg.DisableBatchStream = true
	refs := setupGrpcBench(b, benchShardCount, cfg)
	n := uint64(len(refs))
	var counter atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ref := refs[(counter.Add(1)-1)%n]
			if _, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("Ask failed: %v", err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcUnaryTellAckParallel(b *testing.B) {
	ctx := context.Background()
	cfg := shardgrpc.DefaultConfig()
	cfg.DisableBatchStream = true
	refs := setupGrpcBench(b, benchShardCount, cfg)
	n := uint64(len(refs))
	var counter atomic.Uint64

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ref := refs[(counter.Add(1)-1)%n]
			if err := ref.TellAck(ctx, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("TellAck failed: %v", err)
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
}

func BenchmarkGrpcTellStreamBatch64(b *testing.B) {
	const batchSize = 64
	ctx := context.Background()
	ref := setupGrpcBench(b, 1, shardgrpc.DefaultConfig())[0]

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		s, w := shard.NewStream[rpcMsg](batchSize)
		for range batchSize {
			if err := w.Send(ctx, echoReq{Text: "ok"}); err != nil {
				b.Fatalf("stream write failed: %v", err)
			}
		}
		w.CloseWithError(nil)
		if err := ref.TellStream(ctx, s); err != nil {
			b.Fatalf("TellStream failed: %v", err)
		}
	}
	b.StopTimer()
	totalMsgs := float64(b.N * batchSize)
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/totalMsgs, "ns/msg")
	b.ReportMetric(totalMsgs/b.Elapsed().Seconds(), "msgs/s")
}
