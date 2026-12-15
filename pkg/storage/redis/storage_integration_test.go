//go:build integration

package redis_test

import (
	"context"
	"os"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/espen7/shard/pkg/shard"
	redisstorage "github.com/espen7/shard/pkg/storage/redis"
)

func TestRedisStorageIntegration(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; skipping Redis integration test")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := goredis.NewClient(&goredis.Options{Addr: addr})
	defer func() { _ = client.Close() }()

	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis ping %s: %v", addr, err)
	}

	prefix := "test_" + time.Now().Format("150405.000000") + ":"
	cfg := redisstorage.Config{
		AssignmentsKey: func(r shard.Role) string { return prefix + "assign:" + r.String() },
		PodsKey:        prefix + "pods",
	}
	storage, err := redisstorage.NewStorage(client, cfg)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	watchCh, err := storage.WatchAssignments(watchCtx, shard.DefaultRole)
	if err != nil {
		t.Fatalf("WatchAssignments: %v", err)
	}

	p1 := shard.PodAddress{Host: "127.0.0.1", Port: 5001}
	want := map[shard.ShardID]*shard.PodAddress{
		1: &p1,
		2: nil,
	}
	if err := storage.SaveAssignments(ctx, shard.DefaultRole, want); err != nil {
		t.Fatalf("SaveAssignments: %v", err)
	}

	select {
	case ev := <-watchCh:
		if ev.Err != nil {
			t.Fatalf("watch event error: %v", ev.Err)
		}
		if len(ev.Assignments) != 2 || ev.Assignments[1] == nil || *ev.Assignments[1] != p1 || ev.Assignments[2] != nil {
			t.Fatalf("unexpected watched assignments: %+v", ev.Assignments)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Redis assignment watch event")
	}

	pods := []shard.Pod{
		{Address: p1, Version: "1.0.0", Role: shard.DefaultRole},
	}
	if err := storage.SavePods(ctx, pods); err != nil {
		t.Fatalf("SavePods: %v", err)
	}
	gotPods, err := storage.GetPods(ctx)
	if err != nil || len(gotPods) != 1 || gotPods[0] != pods[0] {
		t.Fatalf("unexpected GetPods: %+v (err=%v)", gotPods, err)
	}

	if err := storage.SavePods(ctx, nil); err != nil {
		t.Fatalf("SavePods empty: %v", err)
	}
	gotPods, err = storage.GetPods(ctx)
	if err != nil || len(gotPods) != 0 {
		t.Fatalf("expected empty pods after replace, got %+v (err=%v)", gotPods, err)
	}
}
