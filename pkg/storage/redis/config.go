package redis

import "github.com/espen7/shard/pkg/shard"

// Config configures Redis key naming for shard assignments and registered pods.
type Config struct {
	AssignmentsKey func(shard.Role) string
	PodsKey        string
}

// DefaultConfig returns a Config matching the reference RedisConfig defaults.
func DefaultConfig() Config {
	return Config{
		AssignmentsKey: func(role shard.Role) string {
			return "shard_assignments:" + role.String()
		},
		PodsKey: "pods",
	}
}

func (c Config) normalized() Config {
	def := DefaultConfig()
	if c.AssignmentsKey == nil {
		c.AssignmentsKey = def.AssignmentsKey
	}
	if c.PodsKey == "" {
		c.PodsKey = def.PodsKey
	}
	return c
}
