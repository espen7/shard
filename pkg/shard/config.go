package shard

import (
	"errors"
	"log/slog"
	"math"
	"time"
)

const (
	// DefaultMailboxCapacity is the default per-entity mailbox queue limit.
	DefaultMailboxCapacity = 4096
	// UnboundedMailbox disables mailbox capacity rejection when assigned to EntityOptions.MailboxCapacity.
	UnboundedMailbox = math.MaxInt
	// NoAskTimeout disables default ask timeout when passed to EntityRefFor or EntityRef.WithTimeout.
	NoAskTimeout time.Duration = -1
)

// Config configures a Sharding pod runtime.
type Config struct {
	Role                            Role
	NumberOfShards                  int
	SelfHost                        string
	ShardingPort                    int
	ShardManagerHost                string
	ShardManagerPort                int
	ShardManagerTimeout             time.Duration
	ServerVersion                   string
	PassivateIdleEntityAfter        time.Duration
	EntityTerminationTimeout        time.Duration
	AskTimeout                      time.Duration
	RefreshAssignmentsRetryInterval time.Duration
	UnhealthyPodReportInterval      time.Duration
	SimulateRemotePods              bool
	UnregisterRetryInterval         time.Duration
	UnregisterRetryCount            int
	EntityInterceptor               EntityInterceptor[any]
	Logger                          *slog.Logger
	Metrics                         ShardingMetrics
}

// DefaultConfig returns a Config matching the reference defaults.
func DefaultConfig() Config {
	return Config{
		Role:                            DefaultRole,
		NumberOfShards:                  300,
		SelfHost:                        "localhost",
		ShardingPort:                    54321,
		ShardManagerHost:                "localhost",
		ShardManagerPort:                8080,
		ShardManagerTimeout:             time.Minute,
		ServerVersion:                   "1.0.0",
		PassivateIdleEntityAfter:        time.Minute,
		EntityTerminationTimeout:        3 * time.Second,
		AskTimeout:                      10 * time.Second,
		RefreshAssignmentsRetryInterval: 5 * time.Second,
		UnhealthyPodReportInterval:      5 * time.Second,
		SimulateRemotePods:              false,
		UnregisterRetryInterval:         3 * time.Second,
		UnregisterRetryCount:            5,
		Logger:                          slog.Default(),
		Metrics:                         NoopShardingMetrics{},
	}
}

// Validate checks configuration invariants and applies non-optional defaults for nil collaborators.
func (c *Config) Validate() error {
	if c.Role == "" {
		return errors.New("shard config: role must not be empty")
	}
	if c.NumberOfShards <= 0 {
		return errors.New("shard config: number of shards must be positive")
	}
	if c.SelfHost == "" {
		return errors.New("shard config: self host must not be empty")
	}
	if c.ShardingPort <= 0 {
		return errors.New("shard config: sharding port must be positive")
	}
	if c.PassivateIdleEntityAfter <= 0 {
		return errors.New("shard config: passivate idle entity after must be positive")
	}
	if c.EntityTerminationTimeout <= 0 {
		return errors.New("shard config: entity termination timeout must be positive")
	}
	if c.RefreshAssignmentsRetryInterval <= 0 {
		return errors.New("shard config: refresh assignments retry interval must be positive")
	}
	if c.UnhealthyPodReportInterval <= 0 {
		return errors.New("shard config: unhealthy pod report interval must be positive")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = NoopShardingMetrics{}
	}
	return nil
}

// SelfAddress returns this pod's PodAddress.
func (c Config) SelfAddress() PodAddress {
	return PodAddress{Host: c.SelfHost, Port: c.ShardingPort}
}

// EntityOptions customizes behavior for a registered EntityTypeKey or TopicTypeKey.
type EntityOptions[Msg any] struct {
	PassivateIdleAfter time.Duration
	Concurrency        int
	MailboxCapacity    int
	LoadEntity         func(Msg) bool
	Interceptor        EntityInterceptor[Msg]
}

// DefaultEntityOptions returns standard entity options (sequential processing, 4096 mailbox).
func DefaultEntityOptions[Msg any]() EntityOptions[Msg] {
	return EntityOptions[Msg]{
		Concurrency:     1,
		MailboxCapacity: DefaultMailboxCapacity,
	}
}

func (o *EntityOptions[Msg]) normalize(defaultIdle time.Duration) {
	if o.PassivateIdleAfter <= 0 {
		o.PassivateIdleAfter = defaultIdle
	}
	if o.Concurrency <= 0 {
		o.Concurrency = 1
	}
	if o.MailboxCapacity <= 0 {
		o.MailboxCapacity = DefaultMailboxCapacity
	}
}
