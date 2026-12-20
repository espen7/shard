// Package manager implements the Shard Manager control plane.
//
// ShardManager tracks registered pods per shard.Role, persists pods and shard
// assignments via shard.Storage, checks pod liveness with shard.PodsHealth, and
// orchestrates graceful rebalancing. During shard handoffs, it drains and
// unassigns shards from the old pod before assigning them to the new pod so
// single-writer ownership is preserved.
//
// During rolling upgrades (when pods report mixed ServerVersion values),
// regular rebalancing pauses and unassigned shards are placed onto the highest
// version pods first.
package manager
