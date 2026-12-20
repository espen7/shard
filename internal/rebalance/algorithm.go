package rebalance

import (
	"cmp"
	"math"
	"math/rand/v2"
	"slices"

	"github.com/espen7/shard/pkg/shard"
)

type shardMove struct {
	shard shard.ShardID
	pod   shard.PodAddress
}

// DecideAssignmentsForUnassigned assigns all currently unassigned shards across eligible pods.
func DecideAssignmentsForUnassigned(
	state State,
) (assignments, unassignments map[shard.PodAddress][]shard.ShardID) {
	unassigned := state.UnassignedShards()
	slices.Sort(unassigned)
	return pickNewPods(unassigned, state, true, 1.0)
}

// DecideAssignmentsForUnbalanced balances excess shards from overloaded pods toward underloaded pods.
// Regular rebalancing is paused during rolling updates (when pods have mixed versions).
func DecideAssignmentsForUnbalanced(
	state State,
	rebalanceRate float64,
	rng *rand.Rand,
) (assignments, unassignments map[shard.PodAddress][]shard.ShardID) {
	shardsPerPod := state.ShardsPerPod()
	var extraShards []shard.ShardID

	if state.AllPodsHaveMaxVersion() {
		avg := state.AverageShardsPerPod()
		// Iterate pods deterministically so tests with a seeded rng are reproducible.
		addrs := make([]shard.PodAddress, 0, len(shardsPerPod))
		for addr := range shardsPerPod {
			addrs = append(addrs, addr)
		}
		slices.SortFunc(addrs, func(a, b shard.PodAddress) int {
			return cmp.Compare(a.String(), b.String())
		})

		for _, addr := range addrs {
			set := shardsPerPod[addr]
			extra := len(set) - avg
			if extra <= 0 {
				continue
			}
			podShards := make([]shard.ShardID, 0, len(set))
			for id := range set {
				podShards = append(podShards, id)
			}
			slices.Sort(podShards)
			if rng != nil {
				rng.Shuffle(len(podShards), func(i, j int) {
					podShards[i], podShards[j] = podShards[j], podShards[i]
				})
			} else {
				rand.Shuffle(len(podShards), func(i, j int) {
					podShards[i], podShards[j] = podShards[j], podShards[i]
				})
			}
			extraShards = append(extraShards, podShards[:extra]...)
		}
	}

	// Sort unassigned shards first, then pods with most shards, then oldest RegisteredAt.
	slices.SortFunc(extraShards, func(a, b shard.ShardID) int {
		addrA := state.Shards[a]
		addrB := state.Shards[b]

		rankA := math.MinInt
		rankB := math.MinInt
		if addrA != nil {
			if set, ok := shardsPerPod[*addrA]; ok {
				rankA = -len(set)
			}
		}
		if addrB != nil {
			if set, ok := shardsPerPod[*addrB]; ok {
				rankB = -len(set)
			}
		}
		if c := cmp.Compare(rankA, rankB); c != 0 {
			return c
		}

		if addrA != nil && addrB != nil {
			metaA := state.Pods[*addrA]
			metaB := state.Pods[*addrB]
			if c := metaA.RegisteredAt.Compare(metaB.RegisteredAt); c != 0 {
				return c
			}
		}
		return cmp.Compare(a, b)
	})

	return pickNewPods(extraShards, state, false, rebalanceRate)
}

func pickNewPods(
	shardsToRebalance []shard.ShardID,
	state State,
	rebalanceImmediately bool,
	rebalanceRate float64,
) (assignments, unassignments map[shard.PodAddress][]shard.ShardID) {
	shardsPerPod := state.ShardsPerPod()
	maxVer, hasMaxVer := state.MaxVersion()

	assignedCounts := make(map[shard.PodAddress]int, len(state.Pods))
	unassignedPods := make(map[shard.PodAddress]struct{})
	moves := make([]shardMove, 0)
	maxPerPod := float64(len(state.Shards)) * rebalanceRate

	for _, id := range shardsToRebalance {
		var bestPod shard.PodAddress
		bestCount := math.MaxInt
		found := false

		for addr, set := range shardsPerPod {
			if hasMaxVer {
				meta, ok := state.Pods[addr]
				if !ok || !versionsEqual(ExtractVersion(meta.Pod.Version), maxVer) {
					continue
				}
			}
			if !rebalanceImmediately && float64(assignedCounts[addr]) >= maxPerPod {
				continue
			}
			if _, wasUnassigned := unassignedPods[addr]; wasUnassigned {
				continue
			}
			count := len(set)
			if !found || count < bestCount || (count == bestCount && addr.String() < bestPod.String()) {
				bestPod = addr
				bestCount = count
				found = true
			}
		}

		if !found {
			continue
		}

		oldAddr := state.Shards[id]
		if oldAddr != nil && *oldAddr == bestPod {
			continue
		}
		oldCount := math.MaxInt
		if oldAddr != nil {
			oldCount = len(shardsPerPod[*oldAddr])
		}
		// Skip if target pod has more, equal, or only 1 fewer shard than source pod.
		if bestCount+1 >= oldCount {
			continue
		}

		if oldAddr != nil {
			delete(shardsPerPod[*oldAddr], id)
			unassignedPods[*oldAddr] = struct{}{}
		}
		shardsPerPod[bestPod][id] = struct{}{}
		assignedCounts[bestPod]++
		moves = append(moves, shardMove{shard: id, pod: bestPod})
	}

	assignments = make(map[shard.PodAddress][]shard.ShardID)
	unassignments = make(map[shard.PodAddress][]shard.ShardID)
	for _, m := range moves {
		assignments[m.pod] = append(assignments[m.pod], m.shard)
		if oldAddr := state.Shards[m.shard]; oldAddr != nil {
			unassignments[*oldAddr] = append(unassignments[*oldAddr], m.shard)
		}
	}
	return assignments, unassignments
}
