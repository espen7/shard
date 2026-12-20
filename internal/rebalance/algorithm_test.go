package rebalance_test

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/espen7/shard/internal/rebalance"
	"github.com/espen7/shard/pkg/shard"
)

func TestRebalanceAlgorithm(t *testing.T) {
	role := shard.DefaultRole
	pod1 := rebalance.PodWithMetadata{Pod: shard.Pod{Address: shard.PodAddress{Host: "1", Port: 1}, Version: "1.0.0", Role: role}}
	pod2 := rebalance.PodWithMetadata{Pod: shard.Pod{Address: shard.PodAddress{Host: "2", Port: 2}, Version: "1.0.0", Role: role}}
	pod3 := rebalance.PodWithMetadata{Pod: shard.Pod{Address: shard.PodAddress{Host: "3", Port: 3}, Version: "1.0.0", Role: role}}

	ptr := func(a shard.PodAddress) *shard.PodAddress {
		cp := a
		return &cp
	}

	t.Run("rebalance unbalanced assignments", func(t *testing.T) {
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address: pod1,
				pod2.Pod.Address: pod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod1.Pod.Address),
			},
		}
		rng := rand.New(rand.NewPCG(1, 2))
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rng)
		if len(assigns) != 1 || len(assigns[pod2.Pod.Address]) != 1 {
			t.Fatalf("expected 1 assignment to pod2, got %+v", assigns)
		}
		if len(unassigns) != 1 || len(unassigns[pod1.Pod.Address]) != 1 {
			t.Fatalf("expected 1 unassignment from pod1, got %+v", unassigns)
		}
	})

	t.Run("do not rebalance to pod with older version", func(t *testing.T) {
		oldPod2 := pod2
		oldPod2.Pod.Version = "0.1.2"
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address:    pod1,
				oldPod2.Pod.Address: oldPod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod1.Pod.Address),
			},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 0 || len(unassigns) != 0 {
			t.Fatalf("expected no rebalance during mixed versions, got assigns=%+v unassigns=%+v", assigns, unassigns)
		}
	})

	t.Run("prioritize newer version for unassigned shards", func(t *testing.T) {
		oldPod1 := pod1
		oldPod1.Pod.Version = "1.0.0"
		newPod2 := pod2
		newPod2.Pod.Version = "2.0.0"
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				oldPod1.Pod.Address: oldPod1,
				newPod2.Pod.Address: newPod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: nil,
				2: nil,
			},
		}
		assigns, _ := rebalance.DecideAssignmentsForUnassigned(state)
		if len(assigns[newPod2.Pod.Address]) != 2 || len(assigns[oldPod1.Pod.Address]) != 0 {
			t.Fatalf("expected all unassigned shards on newer pod2, got %+v", assigns)
		}
	})

	t.Run("do not rebalance when already well balanced", func(t *testing.T) {
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address: pod1,
				pod2.Pod.Address: pod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod2.Pod.Address),
			},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 0 || len(unassigns) != 0 {
			t.Fatalf("expected no changes, got assigns=%+v unassigns=%+v", assigns, unassigns)
		}
	})

	t.Run("do not rebalance when only 1 shard difference", func(t *testing.T) {
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address: pod1,
				pod2.Pod.Address: pod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod1.Pod.Address),
				3: ptr(pod2.Pod.Address),
			},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 0 || len(unassigns) != 0 {
			t.Fatalf("expected no changes for 1-shard diff, got assigns=%+v unassigns=%+v", assigns, unassigns)
		}
	})

	t.Run("rebalance when 2 shard difference", func(t *testing.T) {
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address: pod1,
				pod2.Pod.Address: pod2,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod1.Pod.Address),
				3: ptr(pod1.Pod.Address),
				4: ptr(pod2.Pod.Address),
			},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 1 || len(assigns[pod2.Pod.Address]) != 1 {
			t.Fatalf("expected 1 assignment to pod2, got %+v", assigns)
		}
		if len(unassigns) != 1 || len(unassigns[pod1.Pod.Address]) != 1 {
			t.Fatalf("expected 1 unassignment from pod1, got %+v", unassigns)
		}
	})

	t.Run("pick pod with fewest shards", func(t *testing.T) {
		state := rebalance.State{
			Pods: map[shard.PodAddress]rebalance.PodWithMetadata{
				pod1.Pod.Address: pod1,
				pod2.Pod.Address: pod2,
				pod3.Pod.Address: pod3,
			},
			Shards: map[shard.ShardID]*shard.PodAddress{
				1: ptr(pod1.Pod.Address),
				2: ptr(pod1.Pod.Address),
				3: ptr(pod2.Pod.Address),
			},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 1 || len(assigns[pod3.Pod.Address]) != 1 {
			t.Fatalf("expected pod3 to receive 1 shard, got %+v", assigns)
		}
		if len(unassigns) != 1 || len(unassigns[pod1.Pod.Address]) != 1 {
			t.Fatalf("expected pod1 to lose 1 shard, got %+v", unassigns)
		}
	})

	t.Run("do not rebalance if pod list is empty", func(t *testing.T) {
		state := rebalance.State{
			Pods:   map[shard.PodAddress]rebalance.PodWithMetadata{},
			Shards: map[shard.ShardID]*shard.PodAddress{1: ptr(pod1.Pod.Address)},
		}
		assigns, unassigns := rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rand.New(rand.NewPCG(1, 2)))
		if len(assigns) != 0 || len(unassigns) != 0 {
			t.Fatalf("expected empty changes, got assigns=%+v unassigns=%+v", assigns, unassigns)
		}
	})

	t.Run("balance evenly when 30 nodes start one by one", func(t *testing.T) {
		state := rebalance.NewState(300)
		rng := rand.New(rand.NewPCG(42, 99))
		baseTime := time.Unix(1700000000, 0)

		for podNumber := 1; podNumber <= 30; podNumber++ {
			addr := shard.PodAddress{Host: "node", Port: podNumber}
			state.Pods[addr] = rebalance.PodWithMetadata{
				Pod:          shard.Pod{Address: addr, Version: "v1", Role: role},
				RegisteredAt: baseTime.Add(time.Duration(podNumber) * time.Second),
			}

			var assigns, unassigns map[shard.PodAddress][]shard.ShardID
			if len(state.UnassignedShards()) > 0 {
				assigns, unassigns = rebalance.DecideAssignmentsForUnassigned(state)
			} else {
				assigns, unassigns = rebalance.DecideAssignmentsForUnbalanced(state, 1.0, rng)
			}
			for _, shards := range unassigns {
				for _, id := range shards {
					state.Shards[id] = nil
				}
			}
			for target, shards := range assigns {
				for _, id := range shards {
					state.Shards[id] = ptr(target)
				}
			}
		}

		perPod := state.ShardsPerPod()
		for addr, shards := range perPod {
			if len(shards) != 10 {
				t.Fatalf("pod %s has %d shards, expected 10", addr, len(shards))
			}
		}
	})

	t.Run("version extraction and comparison", func(t *testing.T) {
		cases := []struct {
			a, b string
			want int
		}{
			{"1.0.0", "1.0.0", 0},
			{"1.0.10", "1.0.2", 1},
			{"0.9.9", "1.0.0", -1},
			{"1.2.0-3", "1.2.0-10", -1},
			{"v2.0", "v1.9", -1}, // "v2" is non-numeric, so segments are [0] vs [9]
		}
		for i, tc := range cases {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				got := rebalance.CompareVersion(rebalance.ExtractVersion(tc.a), rebalance.ExtractVersion(tc.b))
				if got != tc.want {
					t.Fatalf("CompareVersion(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
				}
			})
		}
	})
}
