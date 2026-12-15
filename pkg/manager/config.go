package manager

import (
	"errors"
	"log/slog"
	"time"

	"github.com/espen7/shard/pkg/shard"
)

// Config configures a ShardManager instance.
type Config struct {
	NumberOfShards         func(shard.Role) int
	APIPort                int
	RebalanceInterval      time.Duration
	RebalanceRetryInterval time.Duration
	PingTimeout            time.Duration
	PersistRetryInterval   time.Duration
	PersistRetryCount      int
	RebalanceRate          float64
	PodHealthCheckInterval time.Duration
	ShutdownPersistTimeout time.Duration
	Logger                 *slog.Logger
	Metrics                shard.ManagerMetrics
}

// DefaultConfig returns a Config matching the reference ManagerConfig defaults.
func DefaultConfig() Config {
	return Config{
		NumberOfShards:         func(shard.Role) int { return 300 },
		APIPort:                8080,
		RebalanceInterval:      20 * time.Second,
		RebalanceRetryInterval: 10 * time.Second,
		PingTimeout:            3 * time.Second,
		PersistRetryInterval:   3 * time.Second,
		PersistRetryCount:      100,
		RebalanceRate:          0.02,
		PodHealthCheckInterval: time.Minute,
		ShutdownPersistTimeout: 10 * time.Second,
		Logger:                 slog.Default(),
		Metrics:                shard.NoopManagerMetrics{},
	}
}

// Validate checks configuration invariants and fills default collaborators.
func (c *Config) Validate() error {
	if c.NumberOfShards == nil {
		c.NumberOfShards = func(shard.Role) int { return 300 }
	}
	if c.APIPort < 0 {
		return errors.New("manager config: api port must not be negative")
	}
	if c.RebalanceInterval <= 0 {
		return errors.New("manager config: rebalance interval must be positive")
	}
	if c.RebalanceRetryInterval <= 0 {
		return errors.New("manager config: rebalance retry interval must be positive")
	}
	if c.PingTimeout <= 0 {
		return errors.New("manager config: ping timeout must be positive")
	}
	if c.PersistRetryInterval <= 0 {
		return errors.New("manager config: persist retry interval must be positive")
	}
	if c.PersistRetryCount < 0 {
		return errors.New("manager config: persist retry count must not be negative")
	}
	if c.RebalanceRate < 0 || c.RebalanceRate > 1 {
		return errors.New("manager config: rebalance rate must be in [0, 1]")
	}
	if c.PodHealthCheckInterval <= 0 {
		return errors.New("manager config: pod health check interval must be positive")
	}
	if c.ShutdownPersistTimeout <= 0 {
		return errors.New("manager config: shutdown persist timeout must be positive")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Metrics == nil {
		c.Metrics = shard.NoopManagerMetrics{}
	}
	return nil
}
