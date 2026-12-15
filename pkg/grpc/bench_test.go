package grpc_test

import (
	"context"
	"testing"
	"time"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

func BenchmarkGrpcSend(b *testing.B) {
	ctx := context.Background()
	entityType := shard.NewEntityType("bench-rpc", newRPCCodec())
	storage := shard.NewMemoryStorage()
	defer storage.Close()

	grpcPods := shardgrpc.NewPods(shardgrpc.DefaultConfig())
	defer func() { _ = grpcPods.Close() }()

	mgrLis, mgrAddr := listenTCP(&testing.T{})
	mgrCfg := manager.DefaultConfig()
	mgrCfg.NumberOfShards = func(shard.Role) int { return 8 }
	mgrCfg.PodHealthCheckInterval = time.Hour
	mgr, err := manager.Start(ctx, mgrCfg, storage, grpcPods, shard.PingPodsHealth{Pods: grpcPods})
	if err != nil {
		b.Fatalf("manager.Start: %v", err)
	}
	mgrSrv := shardgrpc.NewManagerServer(mgr, shardgrpc.DefaultConfig())
	go func() { _ = mgrSrv.Serve(mgrLis) }()
	defer func() {
		mgrSrv.GracefulStop(ctx)
		_ = mgr.Close(ctx)
	}()

	podLis, podAddr := listenTCP(&testing.T{})
	mgrClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", 5*time.Second, shardgrpc.DefaultConfig())
	if err != nil {
		b.Fatalf("NewManagerClient: %v", err)
	}
	defer func() { _ = mgrClient.Close() }()

	podCfg := shard.DefaultConfig()
	podCfg.SelfHost = podAddr.Host
	podCfg.ShardingPort = podAddr.Port
	podCfg.NumberOfShards = 8
	sharding, err := shard.New(ctx, podCfg, storage, grpcPods, mgrClient)
	if err != nil {
		b.Fatalf("shard.New: %v", err)
	}
	defer func() { _ = sharding.Close(ctx) }()

	unreg, err := shard.RegisterEntity(sharding, entityType, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok {
				return m.Text, nil
			}
			return "", nil
		}), nil, nil
	})
	if err != nil {
		b.Fatalf("RegisterEntity: %v", err)
	}
	defer unreg()

	podSrv := shardgrpc.NewShardingServer(sharding, shardgrpc.DefaultConfig())
	go func() { _ = podSrv.Serve(podLis) }()
	defer podSrv.GracefulStop(ctx)

	if err := sharding.Register(ctx); err != nil {
		b.Fatalf("Register: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(sharding.ThisPodAssignments()) < 8 {
		time.Sleep(10 * time.Millisecond)
	}

	callerCfg := podCfg
	callerCfg.ShardingPort = podAddr.Port + 10000
	caller, err := shard.New(ctx, callerCfg, storage, grpcPods, mgrClient)
	if err != nil {
		b.Fatalf("caller shard.New: %v", err)
	}
	defer func() { _ = caller.Close(ctx) }()

	m := shard.NewMessenger(caller, entityType)
	if _, err := shard.Send[rpcMsg, string](ctx, m, "bench-1", echoReq{Text: "ok"}); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := shard.Send[rpcMsg, string](ctx, m, "bench-1", echoReq{Text: "ok"}); err != nil {
			b.Fatalf("Send failed: %v", err)
		}
	}
}
