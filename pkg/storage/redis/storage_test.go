package redis

import (
	"testing"

	"github.com/espen7/shard/pkg/shard"
)

func TestRedisConfigAndEncoding(t *testing.T) {
	cfg := DefaultConfig().normalized()
	if got := cfg.AssignmentsKey("worker"); got != "shard_assignments:worker" {
		t.Fatalf("unexpected assignments key: %s", got)
	}
	if cfg.PodsKey != "pods" {
		t.Fatalf("unexpected pods key: %s", cfg.PodsKey)
	}

	pods := []shard.Pod{
		{Address: shard.PodAddress{Host: "10.0.0.1", Port: 54321}, Version: "1.0.0 alpha%1", Role: shard.DefaultRole},
		{Address: shard.PodAddress{Host: "10.0.0.2", Port: 54322}, Version: "2.0.0", Role: "worker"},
	}
	args := encodePodsScriptArgs(pods)
	if len(args) != 4 {
		t.Fatalf("expected 4 script args, got %d", len(args))
	}
	if args[0] != "10.0.0.1:54321" || args[1] != "1.0.0%20alpha%251 default" {
		t.Fatalf("unexpected encoded pod args: %v %v", args[0], args[1])
	}

	if _, err := NewStorage(nil, cfg); err == nil {
		t.Fatal("expected error for nil redis client")
	}
}
