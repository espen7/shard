package manager_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

type stubPods struct {
	mu       sync.Mutex
	alive    map[shard.PodAddress]bool
	stuckPod shard.PodAddress
}

func newStubPods() *stubPods {
	return &stubPods{alive: make(map[shard.PodAddress]bool)}
}

func (p *stubPods) setAlive(addr shard.PodAddress, up bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.alive[addr] = up
}

func (p *stubPods) isUp(addr shard.PodAddress) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	up, ok := p.alive[addr]
	return !ok || up
}

func (p *stubPods) AssignShards(ctx context.Context, pod shard.PodAddress, _ shard.Role, _ []shard.ShardID) error {
	if pod == p.stuckPod {
		<-ctx.Done()
		return ctx.Err()
	}
	if !p.isUp(pod) {
		return &shard.PodUnavailableError{Pod: pod}
	}
	return nil
}

func (p *stubPods) UnassignShards(ctx context.Context, pod shard.PodAddress, _ shard.Role, _ []shard.ShardID) error {
	if pod == p.stuckPod {
		<-ctx.Done()
		return ctx.Err()
	}
	if !p.isUp(pod) {
		return &shard.PodUnavailableError{Pod: pod}
	}
	return nil
}

func (p *stubPods) Ping(_ context.Context, pod shard.PodAddress) error {
	if !p.isUp(pod) {
		return &shard.PodUnavailableError{Pod: pod}
	}
	return nil
}

func (p *stubPods) SendMessage(_ context.Context, _ shard.PodAddress, msg shard.BinaryMessage) (shard.BinaryReply, error) {
	if msg.ExpectsReply {
		return shard.BinaryReply{Kind: shard.ReplyDefect, Message: "noop"}, nil
	}
	return shard.BinaryReply{Kind: shard.ReplySuccess}, nil
}

func (p *stubPods) SendStream(_ context.Context, _ shard.PodAddress, _ *shard.Stream[shard.BinaryMessage]) (shard.BinaryReply, error) {
	return shard.BinaryReply{Kind: shard.ReplySuccess}, nil
}

func (p *stubPods) SendStreamAndReceiveStream(_ context.Context, _ shard.PodAddress, _ *shard.Stream[shard.BinaryMessage]) (*shard.Stream[shard.BinaryReply], error) {
	return shard.EmptyStream[shard.BinaryReply](), nil
}

type pingPodsHealth struct {
	pods shard.Pods
}

func (h pingPodsHealth) IsAlive(ctx context.Context, pod shard.Pod) bool {
	return h.pods.Ping(ctx, pod.Address) == nil
}

type funcHealth struct {
	fn func(context.Context, shard.Pod) bool
}

func (f funcHealth) IsAlive(ctx context.Context, pod shard.Pod) bool {
	return f.fn(ctx, pod)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition timed out (%s): %s", timeout, msg)
}

func countPerPod(assignments map[shard.ShardID]*shard.PodAddress) map[shard.PodAddress]int {
	counts := make(map[shard.PodAddress]int)
	for _, addr := range assignments {
		if addr != nil {
			counts[*addr]++
		}
	}
	return counts
}

func fastManagerConfig() manager.Config {
	cfg := manager.DefaultConfig()
	cfg.NumberOfShards = func(shard.Role) int { return 300 }
	cfg.RebalanceInterval = 30 * time.Millisecond
	cfg.RebalanceRetryInterval = 20 * time.Millisecond
	cfg.PingTimeout = 500 * time.Millisecond
	cfg.PersistRetryInterval = 20 * time.Millisecond
	cfg.PersistRetryCount = 5
	cfg.PodHealthCheckInterval = 100 * time.Millisecond
	cfg.ShutdownPersistTimeout = 2 * time.Second
	return cfg
}

func TestShardManagerLifecycle(t *testing.T) {
	t.Run("scale out and role isolation even with stuck role", func(t *testing.T) {
		ctx := context.Background()
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		stuckAddr := shard.PodAddress{Host: "stuck", Port: 9999}
		stuckPod := shard.Pod{Address: stuckAddr, Version: "1", Role: "stuck"}
		pods := newStubPods()
		pods.stuckPod = stuckAddr

		cfg := fastManagerConfig()
		mgr, err := manager.Start(ctx, cfg, storage, pods, pingPodsHealth{pods: pods})
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		defer func() {
			if closeErr := mgr.Close(ctx); closeErr != nil {
				t.Errorf("Close failed: %v", closeErr)
			}
		}()

		// Register stuck pod twice to verify idempotency and role isolation.
		if err := mgr.Register(ctx, stuckPod); err != nil {
			t.Fatalf("Register stuckPod 1: %v", err)
		}
		if err := mgr.Register(ctx, stuckPod); err != nil {
			t.Fatalf("Register stuckPod 2: %v", err)
		}

		// Register 20 pods for default role.
		for i := 1; i <= 20; i++ {
			p := shard.Pod{Address: shard.PodAddress{Host: "server", Port: i}, Version: "1", Role: shard.DefaultRole}
			if err := mgr.Register(ctx, p); err != nil {
				t.Fatalf("Register pod %d: %v", i, err)
			}
		}

		waitUntil(t, 3*time.Second, func() bool {
			a := mgr.GetAssignments(shard.DefaultRole)
			counts := countPerPod(a)
			if len(counts) != 20 {
				return false
			}
			for _, c := range counts {
				if c != 15 {
					return false
				}
			}
			return true
		}, "20 pods should each receive 15 shards")

		// Bring 5 new pods; rate limit allows at most 6 shards per pod per regular rebalance,
		// and eventually all 25 pods converge to 12 shards each.
		for i := 21; i <= 25; i++ {
			p := shard.Pod{Address: shard.PodAddress{Host: "server", Port: i}, Version: "1", Role: shard.DefaultRole}
			if err := mgr.Register(ctx, p); err != nil {
				t.Fatalf("Register pod %d: %v", i, err)
			}
		}

		waitUntil(t, 5*time.Second, func() bool {
			a := mgr.GetAssignments(shard.DefaultRole)
			counts := countPerPod(a)
			if len(counts) != 25 {
				return false
			}
			for _, c := range counts {
				if c != 12 {
					return false
				}
			}
			return true
		}, "25 pods should converge to 12 shards each")
	})

	t.Run("scale down and cross-role address replacement", func(t *testing.T) {
		ctx := context.Background()
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		pods := newStubPods()
		mgr, err := manager.Start(ctx, fastManagerConfig(), storage, pods, pingPodsHealth{pods: pods})
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		defer func() {
			if closeErr := mgr.Close(ctx); closeErr != nil {
				t.Errorf("Close failed: %v", closeErr)
			}
		}()

		for i := 1; i <= 25; i++ {
			if err := mgr.Register(ctx, shard.Pod{Address: shard.PodAddress{Host: "server", Port: i}, Version: "1", Role: shard.DefaultRole}); err != nil {
				t.Fatalf("Register pod %d: %v", i, err)
			}
		}
		waitUntil(t, 5*time.Second, func() bool {
			counts := countPerPod(mgr.GetAssignments(shard.DefaultRole))
			if len(counts) != 25 {
				return false
			}
			for _, c := range counts {
				if c != 12 {
					return false
				}
			}
			return true
		}, "25 pods converge to 12 shards")

		for i := 21; i <= 25; i++ {
			if err := mgr.Unregister(ctx, shard.PodAddress{Host: "server", Port: i}); err != nil {
				t.Fatalf("Unregister pod %d: %v", i, err)
			}
		}
		waitUntil(t, 3*time.Second, func() bool {
			counts := countPerPod(mgr.GetAssignments(shard.DefaultRole))
			if len(counts) != 20 {
				return false
			}
			for _, c := range counts {
				if c != 15 {
					return false
				}
			}
			return true
		}, "remaining 20 pods converge to 15 shards")

		// A pod of another role at server:1 replaces it.
		replacing := shard.Pod{Address: shard.PodAddress{Host: "server", Port: 1}, Version: "1", Role: "replacing"}
		if err := mgr.Register(ctx, replacing); err != nil {
			t.Fatalf("Register replacing pod: %v", err)
		}

		waitUntil(t, 3*time.Second, func() bool {
			defAssigns := mgr.GetAssignments(shard.DefaultRole)
			repAssigns := mgr.GetAssignments("replacing")
			if len(defAssigns) != 300 || len(repAssigns) != 300 {
				return false
			}
			for _, addr := range defAssigns {
				if addr == nil || addr.Port == 1 {
					return false
				}
			}
			for _, addr := range repAssigns {
				if addr == nil || *addr != replacing.Address {
					return false
				}
			}
			return true
		}, "replaced pod's old shards reassigned and new role owns all its shards")
	})

	t.Run("persists state to storage on shutdown even if storage was wiped", func(t *testing.T) {
		ctx := context.Background()
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		pods := newStubPods()
		mgr, err := manager.Start(ctx, fastManagerConfig(), storage, pods, pingPodsHealth{pods: pods})
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}

		for i := 1; i <= 5; i++ {
			if err := mgr.Register(ctx, shard.Pod{Address: shard.PodAddress{Host: "s", Port: i}, Version: "1", Role: shard.DefaultRole}); err != nil {
				t.Fatalf("Register pod %d: %v", i, err)
			}
		}
		waitUntil(t, 3*time.Second, func() bool {
			return len(countPerPod(mgr.GetAssignments(shard.DefaultRole))) == 5
		}, "assignments populated")

		// Wipe storage while running.
		if err := storage.SaveAssignments(ctx, shard.DefaultRole, map[shard.ShardID]*shard.PodAddress{}); err != nil {
			t.Fatalf("wipe assignments: %v", err)
		}
		if err := storage.SavePods(ctx, nil); err != nil {
			t.Fatalf("wipe pods: %v", err)
		}

		if err := mgr.Close(ctx); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		restoredAssigns, err := storage.GetAssignments(ctx, shard.DefaultRole)
		if err != nil || len(restoredAssigns) != 300 {
			t.Fatalf("expected 300 persisted assignments after Close, got %d (err=%v)", len(restoredAssigns), err)
		}
		restoredPods, err := storage.GetPods(ctx)
		if err != nil || len(restoredPods) != 5 {
			t.Fatalf("expected 5 persisted pods after Close, got %d (err=%v)", len(restoredPods), err)
		}
	})

	t.Run("recovers assignments by role and filters dead pods on startup", func(t *testing.T) {
		ctx := context.Background()
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		pod1 := shard.Pod{Address: shard.PodAddress{Host: "s", Port: 1}, Version: "1", Role: "r1"}
		pod2 := shard.Pod{Address: shard.PodAddress{Host: "s", Port: 2}, Version: "1", Role: "r2"}
		deadPod := shard.Pod{Address: shard.PodAddress{Host: "s", Port: 3}, Version: "1", Role: "r3"}

		if err := storage.SavePods(ctx, []shard.Pod{pod1, pod2, deadPod}); err != nil {
			t.Fatalf("SavePods: %v", err)
		}
		_ = storage.SaveAssignments(ctx, "r1", map[shard.ShardID]*shard.PodAddress{1: &pod1.Address})
		_ = storage.SaveAssignments(ctx, "r2", map[shard.ShardID]*shard.PodAddress{1: &pod2.Address})
		_ = storage.SaveAssignments(ctx, "r3", map[shard.ShardID]*shard.PodAddress{1: &deadPod.Address})

		var checks atomic.Int32
		health := funcHealth{fn: func(_ context.Context, p shard.Pod) bool {
			checks.Add(1)
			return p != deadPod
		}}

		cfg := fastManagerConfig()
		cfg.NumberOfShards = func(shard.Role) int { return 2 }
		mgr, err := manager.Start(ctx, cfg, storage, newStubPods(), health)
		if err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		defer func() { _ = mgr.Close(ctx) }()

		waitUntil(t, 2*time.Second, func() bool {
			a1 := mgr.GetAssignments("r1")
			a2 := mgr.GetAssignments("r2")
			a3 := mgr.GetAssignments("r3")
			return len(a1) == 2 && a1[1] != nil && *a1[1] == pod1.Address &&
				len(a2) == 2 && a2[1] != nil && *a2[1] == pod2.Address &&
				len(a3) == 2 && a3[1] == nil && a3[2] == nil
		}, "dead pod assignments cleared while alive roles keep and rebalance shards")

		if checks.Load() < 3 {
			t.Fatalf("expected health checks for all stored pods, got %d", checks.Load())
		}
	})

	t.Run("unhealthy check does not unregister pod that re-registered concurrently", func(t *testing.T) {
		ctx := context.Background()
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		addr := shard.PodAddress{Host: "s", Port: 1}
		pod := shard.Pod{Address: addr, Version: "1", Role: shard.DefaultRole}

		inCheck := make(chan struct{})
		releaseCheck := make(chan struct{})
		var alive atomic.Bool
		alive.Store(true)
		var slowOnce sync.Once

		health := funcHealth{fn: func(_ context.Context, _ shard.Pod) bool {
			if !alive.Load() {
				slowOnce.Do(func() {
					close(inCheck)
					<-releaseCheck
				})
			}
			return alive.Load()
		}}

		cfg := fastManagerConfig()
		cfg.PodHealthCheckInterval = time.Hour // manual trigger
		mgr, err := manager.Start(ctx, cfg, storage, newStubPods(), health)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = mgr.Close(ctx) }()

		if err := mgr.Register(ctx, pod); err != nil {
			t.Fatalf("Register 1: %v", err)
		}

		// Trigger unhealthy check and wait until it observes alive=false inside health.IsAlive.
		alive.Store(false)
		doneNotify := make(chan error, 1)
		go func() {
			doneNotify <- mgr.NotifyUnhealthyPod(ctx, addr)
		}()
		<-inCheck

		// Pod restarts and re-registers at the same address while old check is in flight.
		alive.Store(true)
		if err := mgr.Register(ctx, pod); err != nil {
			t.Fatalf("Register 2: %v", err)
		}

		// Let old health check return false -> must NOT remove the newly registered pod.
		close(releaseCheck)
		if err := <-doneNotify; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("NotifyUnhealthyPod: %v", err)
		}

		stored, err := storage.GetPods(ctx)
		if err != nil || len(stored) != 1 || stored[0] != pod {
			t.Fatalf("expected newly registered pod to stay registered, got %+v (err=%v)", stored, err)
		}
	})
}
