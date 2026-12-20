package rebalance

import (
	"maps"
	"time"

	"github.com/espen7/shard/pkg/shard"
)

// PodWithMetadata pairs a Pod with its registration timestamp.
type PodWithMetadata struct {
	Pod          shard.Pod
	RegisteredAt time.Time
}

// State holds the current pods and shard assignments for a single Role.
type State struct {
	Pods   map[shard.PodAddress]PodWithMetadata
	Shards map[shard.ShardID]*shard.PodAddress
}

// NewState initializes an empty State with numberOfShards unassigned shards (1..numberOfShards).
func NewState(numberOfShards int) State {
	shards := make(map[shard.ShardID]*shard.PodAddress, max(numberOfShards, 0))
	for i := 1; i <= numberOfShards; i++ {
		shards[shard.ShardID(i)] = nil
	}
	return State{
		Pods:   make(map[shard.PodAddress]PodWithMetadata),
		Shards: shards,
	}
}

// Clone returns a deep copy of State (PodAddress pointers are copied cleanly).
func (s State) Clone() State {
	pods := make(map[shard.PodAddress]PodWithMetadata, len(s.Pods))
	maps.Copy(pods, s.Pods)

	shards := make(map[shard.ShardID]*shard.PodAddress, len(s.Shards))
	for id, addr := range s.Shards {
		if addr != nil {
			cp := *addr
			shards[id] = &cp
		} else {
			shards[id] = nil
		}
	}
	return State{Pods: pods, Shards: shards}
}

// UnassignedShards returns all shard IDs not currently assigned to any pod.
func (s State) UnassignedShards() []shard.ShardID {
	var out []shard.ShardID
	for id, addr := range s.Shards {
		if addr == nil {
			out = append(out, id)
		}
	}
	return out
}

// AverageShardsPerPod returns floor(len(Shards) / len(Pods)), or 0 when no pods exist.
func (s State) AverageShardsPerPod() int {
	if len(s.Pods) == 0 {
		return 0
	}
	return len(s.Shards) / len(s.Pods)
}

// ShardsPerPod builds a map from every registered pod address to its assigned shard set.
func (s State) ShardsPerPod() map[shard.PodAddress]map[shard.ShardID]struct{} {
	perPod := make(map[shard.PodAddress]map[shard.ShardID]struct{}, len(s.Pods))
	for addr := range s.Pods {
		perPod[addr] = make(map[shard.ShardID]struct{})
	}
	for id, addr := range s.Shards {
		if addr == nil {
			continue
		}
		set, ok := perPod[*addr]
		if !ok {
			set = make(map[shard.ShardID]struct{})
			perPod[*addr] = set
		}
		set[id] = struct{}{}
	}
	return perPod
}

// MaxVersion returns the highest parsed version across registered pods, if any pods exist.
func (s State) MaxVersion() ([]int, bool) {
	var maxVer []int
	hasAny := false
	for _, meta := range s.Pods {
		v := ExtractVersion(meta.Pod.Version)
		if !hasAny || CompareVersion(v, maxVer) > 0 {
			maxVer = v
			hasAny = true
		}
	}
	return maxVer, hasAny
}

// AllPodsHaveMaxVersion reports whether every registered pod shares the highest version.
func (s State) AllPodsHaveMaxVersion() bool {
	maxVer, ok := s.MaxVersion()
	if !ok {
		return true
	}
	for _, meta := range s.Pods {
		if !versionsEqual(ExtractVersion(meta.Pod.Version), maxVer) {
			return false
		}
	}
	return true
}
