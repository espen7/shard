package k8s

import (
	"log/slog"
	"time"

	"github.com/espen7/shard/pkg/shard"
)

// Config configures Kubernetes-backed pod health checks and caching.
type Config struct {
	CacheSize     int
	CacheDuration time.Duration
	Namespace     func(shard.Role) string
	LabelSelector func(shard.Role) string
	Logger        *slog.Logger
}

// DefaultConfig returns a Config matching the reference K8sConfig defaults.
func DefaultConfig() Config {
	return Config{
		CacheSize:     500,
		CacheDuration: 3 * time.Second,
		Logger:        slog.Default(),
	}
}

func (c Config) normalized() Config {
	if c.CacheSize <= 0 {
		c.CacheSize = 500
	}
	if c.CacheDuration <= 0 {
		c.CacheDuration = 3 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}
