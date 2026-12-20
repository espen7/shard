package k8s

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/espen7/shard/pkg/shard"
)

func TestK8sPodsHealth(t *testing.T) {
	ctx := context.Background()

	t.Run("detects alive and missing pods with namespace and label filters", func(t *testing.T) {
		client := fake.NewClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-1",
				Namespace: "prod",
				Labels:    map[string]string{"app": "guild"},
			},
			Status: corev1.PodStatus{PodIP: "10.1.0.10"},
		})

		// fake.Clientset doesn't filter FieldSelector automatically, so track and enforce FieldSelector in reactor.
		client.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			la := action.(k8stesting.ListAction)
			if la.GetListRestrictions().Fields.String() == "status.podIP=10.1.0.99" {
				return true, &corev1.PodList{}, nil
			}
			return false, nil, nil
		})

		cfg := DefaultConfig()
		cfg.Namespace = func(shard.Role) string { return "prod" }
		cfg.LabelSelector = func(shard.Role) string { return "app=guild" }

		h, err := NewPodsHealth(client, cfg)
		if err != nil {
			t.Fatalf("NewPodsHealth: %v", err)
		}

		alivePod := shard.Pod{Address: shard.PodAddress{Host: "10.1.0.10", Port: 54321}, Version: "1", Role: shard.DefaultRole}
		deadPod := shard.Pod{Address: shard.PodAddress{Host: "10.1.0.99", Port: 54321}, Version: "1", Role: shard.DefaultRole}

		if !h.IsAlive(ctx, alivePod) {
			t.Fatal("expected alivePod to be alive")
		}
		if h.IsAlive(ctx, deadPod) {
			t.Fatal("expected deadPod to be reported not alive")
		}
	})

	t.Run("caches results for CacheDuration and deduplicates concurrent checks", func(t *testing.T) {
		client := fake.NewClientset(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"},
			Status:     corev1.PodStatus{PodIP: "10.2.0.1"},
		})
		var calls atomic.Int32
		client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			calls.Add(1)
			time.Sleep(25 * time.Millisecond)
			return false, nil, nil
		})

		now := time.Unix(1700000000, 0)
		var nowMu sync.Mutex

		cfg := DefaultConfig()
		cfg.CacheSize = 2
		cfg.CacheDuration = 5 * time.Second
		h, err := NewPodsHealth(client, cfg)
		if err != nil {
			t.Fatalf("NewPodsHealth: %v", err)
		}
		h.nowFn = func() time.Time {
			nowMu.Lock()
			defer nowMu.Unlock()
			return now
		}

		pod := shard.Pod{Address: shard.PodAddress{Host: "10.2.0.1", Port: 1}, Version: "1", Role: shard.DefaultRole}

		// Concurrent checks collapse into 1 API call via singleflight.
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if !h.IsAlive(ctx, pod) {
					t.Error("expected pod alive")
				}
			}()
		}
		wg.Wait()
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected 1 k8s API call with singleflight+cache, got %d", got)
		}

		// Subsequent check within TTL hits cache.
		if !h.IsAlive(ctx, pod) || calls.Load() != 1 {
			t.Fatalf("expected cache hit, calls=%d", calls.Load())
		}

		// Advance clock past TTL -> refreshes from k8s API.
		nowMu.Lock()
		now = now.Add(6 * time.Second)
		nowMu.Unlock()
		if !h.IsAlive(ctx, pod) || calls.Load() != 2 {
			t.Fatalf("expected cache expiry refresh, calls=%d", calls.Load())
		}
	})

	t.Run("fails open returning true when Kubernetes API fails", func(t *testing.T) {
		client := fake.NewClientset()
		client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver unreachable")
		})

		h, err := NewPodsHealth(client, DefaultConfig())
		if err != nil {
			t.Fatalf("NewPodsHealth: %v", err)
		}
		pod := shard.Pod{Address: shard.PodAddress{Host: "10.3.0.1", Port: 1}, Version: "1", Role: shard.DefaultRole}
		if !h.IsAlive(ctx, pod) {
			t.Fatal("expected IsAlive to fail open (true) on k8s error")
		}
	})

	t.Run("bounded cache evicts oldest when exceeding CacheSize", func(t *testing.T) {
		client := fake.NewClientset()
		cfg := DefaultConfig()
		cfg.CacheSize = 2
		h, err := NewPodsHealth(client, cfg)
		if err != nil {
			t.Fatalf("NewPodsHealth: %v", err)
		}
		for i := 1; i <= 5; i++ {
			_ = h.IsAlive(ctx, shard.Pod{Address: shard.PodAddress{Host: "10.4.0.1", Port: i}, Version: "1", Role: shard.DefaultRole})
		}
		h.mu.Lock()
		sz := len(h.cache)
		h.mu.Unlock()
		if sz > 2 {
			t.Fatalf("expected cache size <= 2, got %d", sz)
		}
	})
}
