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

func (NoopShardingMetrics) SetShards(Role, int)             {}
func (NoopShardingMetrics) AddShards(Role, int)             {}
func (NoopShardingMetrics) AddEntities(Role, string, int)   {}
func (NoopShardingMetrics) AddSingletons(Role, string, int) {}

// NoopManagerMetrics is a zero-overhead default ManagerMetrics implementation.
type NoopManagerMetrics struct{}

func (NoopManagerMetrics) SetPods(Role, int)                       {}
func (NoopManagerMetrics) SetAssignedShards(Role, PodAddress, int) {}
func (NoopManagerMetrics) SetUnassignedShards(Role, int)           {}
func (NoopManagerMetrics) IncRebalances(Role)                      {}
func (NoopManagerMetrics) IncPodHealthChecked(PodAddress)          {}
