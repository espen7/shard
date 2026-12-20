package k8s

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/espen7/shard/pkg/shard"
)

type cacheEntry struct {
	alive     bool
	expiresAt time.Time
}

// PodsHealth checks pod liveness against the Kubernetes API with bounded TTL caching.
// If communicating with the Kubernetes API fails, it logs the error and conservatively reports
// the pod as alive to prevent split-brain shard reassignment.
type PodsHealth struct {
	client kubernetes.Interface
	cfg    Config
	nowFn  func() time.Time

	group singleflight.Group

	mu    sync.Mutex
	cache map[shard.Pod]cacheEntry
}

// NewPodsHealth creates a Kubernetes PodsHealth checker.
func NewPodsHealth(client kubernetes.Interface, cfg Config) (*PodsHealth, error) {
	if client == nil {
		return nil, errors.New("k8s pods health: client must not be nil")
	}
	return &PodsHealth{
		client: client,
		cfg:    cfg.normalized(),
		nowFn:  time.Now,
		cache:  make(map[shard.Pod]cacheEntry),
	}, nil
}

// IsAlive reports whether pod still exists in Kubernetes by matching status.podIP.
func (h *PodsHealth) IsAlive(ctx context.Context, pod shard.Pod) bool {
	now := h.nowFn()
	h.mu.Lock()
	if entry, ok := h.cache[pod]; ok && now.Before(entry.expiresAt) {
		h.mu.Unlock()
		return entry.alive
	}
	h.mu.Unlock()

	key := fmt.Sprintf("%s|%s|%s", pod.Address.String(), pod.Version, pod.Role)
	v, _, _ := h.group.Do(key, func() (any, error) {
		// Re-check cache inside singleflight in case another caller just populated it.
		curNow := h.nowFn()
		h.mu.Lock()
		if entry, ok := h.cache[pod]; ok && curNow.Before(entry.expiresAt) {
			h.mu.Unlock()
			return entry.alive, nil
		}
		h.mu.Unlock()

		alive := h.queryPod(ctx, pod)

		h.mu.Lock()
		h.putLocked(pod, alive, h.nowFn().Add(h.cfg.CacheDuration))
		h.mu.Unlock()

		return alive, nil
	})
	alive, _ := v.(bool)
	return alive
}

func (h *PodsHealth) queryPod(ctx context.Context, pod shard.Pod) bool {
	var namespace string
	if h.cfg.Namespace != nil {
		namespace = h.cfg.Namespace(pod.Role)
	}
	var labelSelector string
	if h.cfg.LabelSelector != nil {
		labelSelector = h.cfg.LabelSelector(pod.Role)
	}

	list, err := h.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		Limit:         1,
		FieldSelector: "status.podIP=" + pod.Address.Host,
		LabelSelector: labelSelector,
	})
	if err != nil {
		h.cfg.Logger.Error("error communicating with k8s", "pod", pod.Address, "err", err)
		return true
	}

	alive := len(list.Items) > 0
	if !alive {
		h.cfg.Logger.Warn("pod is not found in k8s", "pod", pod.Address)
	}
	return alive
}

func (h *PodsHealth) putLocked(pod shard.Pod, alive bool, expiresAt time.Time) {
	if _, exists := h.cache[pod]; !exists && len(h.cache) >= h.cfg.CacheSize {
		now := h.nowFn()
		for k, e := range h.cache {
			if !now.Before(e.expiresAt) {
				delete(h.cache, k)
			}
		}
		// If still at capacity after purging expired entries, evict the entry expiring soonest.
		if len(h.cache) >= h.cfg.CacheSize {
			var oldestKey shard.Pod
			var oldestTime time.Time
			first := true
			for k, e := range h.cache {
				if first || e.expiresAt.Before(oldestTime) {
					oldestKey = k
					oldestTime = e.expiresAt
					first = false
				}
			}
			if !first {
				delete(h.cache, oldestKey)
			}
		}
	}
	h.cache[pod] = cacheEntry{alive: alive, expiresAt: expiresAt}
}
