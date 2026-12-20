package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	goredis "github.com/redis/go-redis/v9"

	"github.com/espen7/shard/pkg/shard"
)

var replacePodsScript = goredis.NewScript(`
redis.call('DEL', KEYS[1])
for i = 1, #ARGV, 2 do
  redis.call('HSET', KEYS[1], ARGV[i], ARGV[i + 1])
end
return redis.status_reply('OK')
`)

// Storage implements shard.Storage using Redis hashes, Lua atomic replacement, and Pub/Sub.
type Storage struct {
	client goredis.UniversalClient
	cfg    Config
}

// NewStorage creates a Redis-backed Storage using client and cfg.
func NewStorage(client goredis.UniversalClient, cfg Config) (*Storage, error) {
	if client == nil {
		return nil, errors.New("redis storage: client must not be nil")
	}
	return &Storage{
		client: client,
		cfg:    cfg.normalized(),
	}, nil
}

// GetAssignments reads all shard assignments for role from its Redis hash.
func (s *Storage) GetAssignments(ctx context.Context, role shard.Role) (map[shard.ShardID]*shard.PodAddress, error) {
	raw, err := s.client.HGetAll(ctx, s.cfg.AssignmentsKey(role)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis get assignments for role %s: %w", role, err)
	}
	out := make(map[shard.ShardID]*shard.PodAddress, len(raw))
	for k, v := range raw {
		id, convErr := strconv.Atoi(k)
		if convErr != nil {
			continue
		}
		if v == "" {
			out[shard.ShardID(id)] = nil
			continue
		}
		if addr, ok := shard.ParsePodAddress(v); ok {
			cp := addr
			out[shard.ShardID(id)] = &cp
		}
	}
	return out, nil
}

// SaveAssignments persists assignments for role and publishes a change notification.
func (s *Storage) SaveAssignments(ctx context.Context, role shard.Role, assignments map[shard.ShardID]*shard.PodAddress) error {
	key := s.cfg.AssignmentsKey(role)
	if len(assignments) > 0 {
		fields := make(map[string]any, len(assignments))
		for id, addr := range assignments {
			if addr == nil {
				fields[strconv.Itoa(int(id))] = ""
			} else {
				fields[strconv.Itoa(int(id))] = addr.String()
			}
		}
		if err := s.client.HSet(ctx, key, fields).Err(); err != nil {
			return fmt.Errorf("redis save assignments for role %s: %w", role, err)
		}
	}
	if err := s.client.Publish(ctx, key, "ping").Err(); err != nil {
		return fmt.Errorf("redis publish assignments for role %s: %w", role, err)
	}
	return nil
}

// WatchAssignments subscribes to Redis Pub/Sub notifications for role and emits updated snapshots.
func (s *Storage) WatchAssignments(ctx context.Context, role shard.Role) (<-chan shard.AssignmentsEvent, error) {
	key := s.cfg.AssignmentsKey(role)
	pubsub := s.client.Subscribe(ctx, key)
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, fmt.Errorf("redis subscribe assignments for role %s: %w", role, err)
	}

	out := make(chan shard.AssignmentsEvent, 16)
	msgCh := pubsub.Channel()

	go func() {
		defer close(out)
		defer func() {
			// Best-effort unsubscribe/close when ctx ends or pubsub stops.
			_ = pubsub.Close()
		}()

		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-msgCh:
				if !ok {
					return
				}
				assignments, err := s.GetAssignments(ctx, role)
				if ctx.Err() != nil {
					return
				}
				ev := shard.AssignmentsEvent{Assignments: assignments, Err: err}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
				if err != nil {
					return
				}
			}
		}
	}()

	return out, nil
}

// GetPods reads all registered pods from the Redis pods hash.
func (s *Storage) GetPods(ctx context.Context) ([]shard.Pod, error) {
	raw, err := s.client.HGetAll(ctx, s.cfg.PodsKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redis get pods: %w", err)
	}
	out := make([]shard.Pod, 0, len(raw))
	for k, v := range raw {
		addr, ok := shard.ParsePodAddress(k)
		if !ok {
			continue
		}
		if pod, ok := shard.DecodePodValue(addr, v); ok {
			out = append(out, pod)
		}
	}
	return out, nil
}

// SavePods atomically replaces the Redis pods hash with pods using a Lua script.
func (s *Storage) SavePods(ctx context.Context, pods []shard.Pod) error {
	args := encodePodsScriptArgs(pods)
	if err := replacePodsScript.Run(ctx, s.client, []string{s.cfg.PodsKey}, args...).Err(); err != nil {
		return fmt.Errorf("redis save pods: %w", err)
	}
	return nil
}

func encodePodsScriptArgs(pods []shard.Pod) []any {
	args := make([]any, 0, len(pods)*2)
	for _, pod := range pods {
		args = append(args, pod.Address.String(), shard.EncodePodValue(pod))
	}
	return args
}
