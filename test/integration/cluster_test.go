package integration_test

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

type kvMsg interface{ isKVMsg() }
type kvPut struct{ Val string }
type kvGet struct{}

func (kvPut) isKVMsg() {}
func (kvGet) isKVMsg() {}

func newKVCodec() *shard.JSONCodec[kvMsg] {
	c := shard.NewJSONCodec[kvMsg]()
	shard.RegisterType[kvMsg, kvPut](c, "put")
	shard.RegisterType[kvMsg, kvGet](c, "get")
	shard.RegisterType[kvMsg, string](c, "string")
	return c
}

type testPod struct {
	addr      shard.PodAddress
	sharding  *shard.Sharding
	server    *shardgrpc.ShardingServer
	mgrClient *shardgrpc.ManagerClient
	pods      *shardgrpc.GrpcPods
	unreg     func()
	srvDone   chan error
	stopped   atomic.Bool
}

func startTestPod(
	t *testing.T,
	ctx context.Context,
	mgrAddr shard.PodAddress,
	storage shard.Storage,
	kvKey *shard.EntityTypeKey[kvMsg],
	version string,
	numShards int,
	singletonActive *atomic.Int32,
) *testPod {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen pod: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(lis.Addr().String())
	port, _ := strconv.Atoi(portStr)
	addr := shard.PodAddress{Host: host, Port: port}

	grpcCfg := shardgrpc.DefaultConfig()
	pods := shardgrpc.NewPods(grpcCfg)
	mgrClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), version, 2*time.Second, grpcCfg)
	if err != nil {
		t.Fatalf("NewManagerClient: %v", err)
	}

	cfg := shard.DefaultConfig()
	cfg.SelfHost = addr.Host
	cfg.ShardingPort = addr.Port
	cfg.ServerVersion = version
	cfg.NumberOfShards = numShards
	cfg.RefreshAssignmentsRetryInterval = 25 * time.Millisecond
	cfg.UnhealthyPodReportInterval = 25 * time.Millisecond
	cfg.EntityTerminationTimeout = 200 * time.Millisecond
	cfg.UnregisterRetryInterval = 20 * time.Millisecond
	cfg.UnregisterRetryCount = 1
	cfg.AskTimeout = 2 * time.Second

	s, err := shard.New(ctx, cfg, storage, pods, mgrClient)
	if err != nil {
		t.Fatalf("shard.New: %v", err)
	}

	if singletonActive != nil {
		s.RegisterSingleton("cluster-singleton", func(c context.Context) {
			singletonActive.Add(1)
			defer singletonActive.Add(-1)
			<-c.Done()
		})
	}

	unreg, err := shard.RegisterEntity(s, kvKey, func(_ context.Context, _ string) (shard.EntityHandler[kvMsg], func(context.Context) error, error) {
		var val string
		return shard.EntityHandlerFunc[kvMsg](func(_ context.Context, msg kvMsg) (any, error) {
			switch m := msg.(type) {
			case kvPut:
				val = m.Val
				return addr.String(), nil
			case kvGet:
				return val, nil
			default:
				return "", nil
			}
		}), nil, nil
	})
	if err != nil {
		t.Fatalf("RegisterEntity: %v", err)
	}

	srv := shardgrpc.NewShardingServer(s, grpcCfg)
	srvDone := make(chan error, 1)
	go func() {
		srvDone <- srv.Serve(lis)
	}()

	if err := s.Register(ctx); err != nil {
		t.Fatalf("Register pod %s: %v", addr, err)
	}

	return &testPod{
		addr:      addr,
		sharding:  s,
		server:    srv,
		mgrClient: mgrClient,
		pods:      pods,
		unreg:     unreg,
		srvDone:   srvDone,
	}
}

func (p *testPod) stopGracefully(ctx context.Context) {
	if !p.stopped.CompareAndSwap(false, true) {
		return
	}
	_ = p.sharding.Unregister(ctx)
	p.unreg()
	p.server.GracefulStop(ctx)
	<-p.srvDone
	_ = p.sharding.Close(ctx)
	_ = p.mgrClient.Close()
	_ = p.pods.Close()
}

func (p *testPod) killImmediately(ctx context.Context) {
	if !p.stopped.CompareAndSwap(false, true) {
		return
	}
	p.unreg()
	p.server.GracefulStop(ctx)
	<-p.srvDone
	_ = p.sharding.Close(ctx)
	_ = p.mgrClient.Close()
	_ = p.pods.Close()
}

func waitCond(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out (%s): %s", timeout, msg)
}

func TestMultiPodClusterEndToEnd(t *testing.T) {
	ctx := context.Background()
	const numShards = 24
	kvKey := shard.NewEntityTypeKey("kv", newKVCodec())

	storage := shard.NewMemoryStorage()
	defer storage.Close()

	mgrLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen manager: %v", err)
	}
	mgrHost, mgrPortStr, _ := net.SplitHostPort(mgrLis.Addr().String())
	mgrPort, _ := strconv.Atoi(mgrPortStr)
	mgrAddr := shard.PodAddress{Host: mgrHost, Port: mgrPort}

	grpcCfg := shardgrpc.DefaultConfig()
	mgrPods := shardgrpc.NewPods(grpcCfg)
	defer func() { _ = mgrPods.Close() }()

	// Track simulated hard-killed pods for PodsHealth.
	var deadMu sync.Mutex
	deadPods := make(map[shard.PodAddress]bool)
	health := &testClusterHealth{
		pods: mgrPods,
		isDead: func(addr shard.PodAddress) bool {
			deadMu.Lock()
			defer deadMu.Unlock()
			return deadPods[addr]
		},
	}

	mgrCfg := manager.DefaultConfig()
	mgrCfg.NumberOfShards = func(shard.Role) int { return numShards }
	mgrCfg.RebalanceInterval = 40 * time.Millisecond
	mgrCfg.RebalanceRetryInterval = 30 * time.Millisecond
	mgrCfg.PingTimeout = 300 * time.Millisecond
	mgrCfg.PodHealthCheckInterval = 120 * time.Millisecond
	mgrCfg.ShutdownPersistTimeout = time.Second

	mgr, err := manager.Start(ctx, mgrCfg, storage, mgrPods, health)
	if err != nil {
		t.Fatalf("manager.Start: %v", err)
	}
	mgrSrv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgrSrv.Serve(mgrLis) }()
	var mgrStopped atomic.Bool
	stopManager := func() {
		if mgrStopped.CompareAndSwap(false, true) {
			mgrSrv.GracefulStop(ctx)
			<-mgrDone
			_ = mgr.Close(ctx)
		}
	}
	defer stopManager()

	var singletonActive atomic.Int32
	p1 := startTestPod(t, ctx, mgrAddr, storage, kvKey, "1.0.0", numShards, &singletonActive)
	defer p1.stopGracefully(ctx)
	p2 := startTestPod(t, ctx, mgrAddr, storage, kvKey, "1.0.0", numShards, &singletonActive)
	defer p2.stopGracefully(ctx)
	p3 := startTestPod(t, ctx, mgrAddr, storage, kvKey, "1.0.0", numShards, &singletonActive)
	defer p3.stopGracefully(ctx)

	// 1. Verify even distribution across 3 pods (8 shards each) and exactly 1 running singleton.
	waitCond(t, 5*time.Second, func() bool {
		return len(p1.sharding.ThisPodAssignments()) == 8 &&
			len(p2.sharding.ThisPodAssignments()) == 8 &&
			len(p3.sharding.ThisPodAssignments()) == 8 &&
			singletonActive.Load() == 1
	}, "3 pods converge to 8 shards each with 1 active singleton")

	// 2. Cross-pod routing consistency across all pods.
	for i := range 20 {
		id := fmt.Sprintf("key-%d", i)
		ref1 := shard.EntityRefFor(p1.sharding, kvKey, id)
		ref2 := shard.EntityRefFor(p2.sharding, kvKey, id)
		ref3 := shard.EntityRefFor(p3.sharding, kvKey, id)
		owner1, err := shard.Ask[kvMsg, string](ctx, ref1, kvPut{Val: fmt.Sprintf("v-%d", i)})
		if err != nil {
			t.Fatalf("kvPut %s: %v", id, err)
		}
		got2, err := shard.Ask[kvMsg, string](ctx, ref2, kvGet{})
		if err != nil || got2 != fmt.Sprintf("v-%d", i) {
			t.Fatalf("kvGet from p2 for %s = %q (err=%v, owner=%s)", id, got2, err, owner1)
		}
		got3, err := shard.Ask[kvMsg, string](ctx, ref3, kvGet{})
		if err != nil || got3 != fmt.Sprintf("v-%d", i) {
			t.Fatalf("kvGet from p3 for %s = %q (err=%v)", id, got3, err)
		}
	}

	// 3. Gracefully unregister the pod holding shard 1 and verify singleton migrates and remaining pods hold 12 shards each.
	shard1Pod := p1
	if p2.sharding.IsSingletonNode() {
		shard1Pod = p2
	} else if p3.sharding.IsSingletonNode() {
		shard1Pod = p3
	}
	shard1Pod.stopGracefully(ctx)

	var survivors []*testPod
	for _, p := range []*testPod{p1, p2, p3} {
		if p != shard1Pod {
			survivors = append(survivors, p)
		}
	}
	waitCond(t, 5*time.Second, func() bool {
		return len(survivors[0].sharding.ThisPodAssignments()) == 12 &&
			len(survivors[1].sharding.ThisPodAssignments()) == 12 &&
			singletonActive.Load() == 1
	}, "2 surviving pods converge to 12 shards each and singleton stays active=1")

	// 4. Rolling update: register newer version pod (2.0.0) and verify it receives shards preferentially.
	p4 := startTestPod(t, ctx, mgrAddr, storage, kvKey, "2.0.0", numShards, &singletonActive)
	defer p4.stopGracefully(ctx)

	// Kill one older pod abruptly so unassigned shards go strictly to highest version pod (p4).
	killed := survivors[0]
	deadMu.Lock()
	deadPods[killed.addr] = true
	deadMu.Unlock()
	killed.killImmediately(ctx)

	// Ask a message to trigger unhealthy detection or let health loop catch it, then verify p4 gets unassigned shards.
	survivor := survivors[1]
	failoverRef := shard.EntityRefFor(survivor.sharding, kvKey, "failover-key")
	if _, err := shard.Ask[kvMsg, string](ctx, failoverRef, kvPut{Val: "ok"}); err != nil {
		t.Fatalf("Ask after failover should transparently succeed: %v", err)
	}
	if got, err := shard.Ask[kvMsg, string](ctx, failoverRef, kvGet{}); err != nil || got != "ok" {
		t.Fatalf("kvGet after failover = %q (err=%v)", got, err)
	}

	waitCond(t, 5*time.Second, func() bool {
		return len(p4.sharding.ThisPodAssignments()) >= 12
	}, "newer version pod p4 should take over unassigned shards from dead pod")

	// 5. Data-plane continuity: stop ShardManager completely and verify pod-to-pod traffic continues.
	stopManager()
	noMgrRef4 := shard.EntityRefFor(p4.sharding, kvKey, "no-mgr-key")
	noMgrRefS := shard.EntityRefFor(survivor.sharding, kvKey, "no-mgr-key")
	if _, err := shard.Ask[kvMsg, string](ctx, noMgrRef4, kvPut{Val: "resilient"}); err != nil {
		t.Fatalf("data plane failed after ShardManager stopped: %v", err)
	}
	if got, err := shard.Ask[kvMsg, string](ctx, noMgrRefS, kvGet{}); err != nil || got != "resilient" {
		t.Fatalf("cross-pod read failed while ShardManager down: %q (err=%v)", got, err)
	}
}

type testClusterHealth struct {
	pods   shard.Pods
	isDead func(shard.PodAddress) bool
}

func (h *testClusterHealth) IsAlive(ctx context.Context, pod shard.Pod) bool {
	if h.isDead(pod.Address) {
		return false
	}
	return h.pods.Ping(ctx, pod.Address) == nil
}
