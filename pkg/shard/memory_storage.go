package shard

import (
	"context"
	"slices"
	"sync"

	"github.com/espen7/shard/internal/hub"
)

// MemoryStorage is a thread-safe in-memory Storage implementation suitable for single-node
// testing and local development.
type MemoryStorage struct {
	mu          sync.RWMutex
	assignments map[Role]map[ShardID]*PodAddress
	hubs        map[Role]*hub.Hub[map[ShardID]*PodAddress]
	pods        []Pod
	closed      bool
}

// NewMemoryStorage creates a new empty MemoryStorage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{
		assignments: make(map[Role]map[ShardID]*PodAddress),
		hubs:        make(map[Role]*hub.Hub[map[ShardID]*PodAddress]),
	}
}

// GetAssignments returns a copy of the stored shard assignments for role.
func (s *MemoryStorage) GetAssignments(_ context.Context, role Role) (map[ShardID]*PodAddress, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneAssignmentMap(s.assignments[role]), nil
}

// SaveAssignments replaces the stored assignments for role and notifies watchers.
func (s *MemoryStorage) SaveAssignments(_ context.Context, role Role, assignments map[ShardID]*PodAddress) error {
	cp := cloneAssignmentMap(assignments)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return context.Canceled
	}
	s.assignments[role] = cp
	h := s.getOrCreateHubLocked(role)
	s.mu.Unlock()

	h.Publish(cloneAssignmentMap(cp))
	return nil
}

// WatchAssignments emits assignment snapshots whenever SaveAssignments updates role.
func (s *MemoryStorage) WatchAssignments(ctx context.Context, role Role) (<-chan AssignmentsEvent, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ch := make(chan AssignmentsEvent)
		close(ch)
		return ch, nil
	}
	h := s.getOrCreateHubLocked(role)
	sub := h.Subscribe(ctx)
	s.mu.Unlock()

	out := make(chan AssignmentsEvent, 16)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case snap, ok := <-sub:
				if !ok {
					return
				}
				select {
				case out <- AssignmentsEvent{Assignments: snap}:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

// GetPods returns a copy of the registered pods slice.
func (s *MemoryStorage) GetPods(_ context.Context) ([]Pod, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.pods), nil
}

// SavePods replaces the stored registered pods list.
func (s *MemoryStorage) SavePods(_ context.Context, pods []Pod) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pods = slices.Clone(pods)
	return nil
}

// Close closes all watcher hubs created by this MemoryStorage.
func (s *MemoryStorage) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	hubs := make([]*hub.Hub[map[ShardID]*PodAddress], 0, len(s.hubs))
	for _, h := range s.hubs {
		hubs = append(hubs, h)
	}
	s.mu.Unlock()

	for _, h := range hubs {
		h.Close()
	}
}

func (s *MemoryStorage) getOrCreateHubLocked(role Role) *hub.Hub[map[ShardID]*PodAddress] {
	h, ok := s.hubs[role]
	if !ok {
		h = hub.New[map[ShardID]*PodAddress](16)
		s.hubs[role] = h
	}
	return h
}

func cloneAssignmentMap(src map[ShardID]*PodAddress) map[ShardID]*PodAddress {
	if len(src) == 0 {
		return map[ShardID]*PodAddress{}
	}
	out := make(map[ShardID]*PodAddress, len(src))
	for id, addr := range src {
		if addr != nil {
			cp := *addr
			out[id] = &cp
		} else {
			out[id] = nil
		}
	}
	return out
}
