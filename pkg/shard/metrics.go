package shard

// ShardingMetrics records pod-level sharding gauges.
type ShardingMetrics interface {
	SetShards(role Role, count int)
	AddShards(role Role, delta int)
	AddEntities(role Role, entityType string, delta int)
	AddSingletons(role Role, name string, delta int)
}

// ManagerMetrics records Shard Manager gauges and counters.
type ManagerMetrics interface {
	SetPods(role Role, count int)
	SetAssignedShards(role Role, pod PodAddress, count int)
	SetUnassignedShards(role Role, count int)
	IncRebalances(role Role)
	IncPodHealthChecked(pod PodAddress)
}

// NoopShardingMetrics is a zero-overhead default ShardingMetrics implementation.
type NoopShardingMetrics struct{}

// SetShards implements ShardingMetrics as a no-op.
func (NoopShardingMetrics) SetShards(Role, int) {}

// AddShards implements ShardingMetrics as a no-op.
func (NoopShardingMetrics) AddShards(Role, int) {}

// AddEntities implements ShardingMetrics as a no-op.
func (NoopShardingMetrics) AddEntities(Role, string, int) {}

// AddSingletons implements ShardingMetrics as a no-op.
func (NoopShardingMetrics) AddSingletons(Role, string, int) {}

// NoopManagerMetrics is a zero-overhead default ManagerMetrics implementation.
type NoopManagerMetrics struct{}

// SetPods implements ManagerMetrics as a no-op.
func (NoopManagerMetrics) SetPods(Role, int) {}

// SetAssignedShards implements ManagerMetrics as a no-op.
func (NoopManagerMetrics) SetAssignedShards(Role, PodAddress, int) {}

// SetUnassignedShards implements ManagerMetrics as a no-op.
func (NoopManagerMetrics) SetUnassignedShards(Role, int) {}

// IncRebalances implements ManagerMetrics as a no-op.
func (NoopManagerMetrics) IncRebalances(Role) {}

// IncPodHealthChecked implements ManagerMetrics as a no-op.
func (NoopManagerMetrics) IncPodHealthChecked(PodAddress) {}
