package shard

import (
	"context"
	"sync"
)

// NoopPods is a Pods implementation that does nothing and returns Defect for reply-expecting messages.
type NoopPods struct{}

// AssignShards implements Pods as a no-op.
func (NoopPods) AssignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }

// UnassignShards implements Pods as a no-op.
func (NoopPods) UnassignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }

// Ping implements Pods as a no-op.
func (NoopPods) Ping(context.Context, PodAddress) error { return nil }

// SendMessage implements Pods, returning ReplyDefect when msg.ExpectsReply is true.
func (NoopPods) SendMessage(_ context.Context, _ PodAddress, msg BinaryMessage) (BinaryReply, error) {
	if msg.ExpectsReply {
		return BinaryReply{Kind: ReplyDefect, Message: "NoopPods sends no messages"}, nil
	}
	return BinaryReply{Kind: ReplySuccess}, nil
}

// SendStream implements Pods as a no-op.
func (NoopPods) SendStream(context.Context, PodAddress, *Stream[BinaryMessage]) (BinaryReply, error) {
	return BinaryReply{Kind: ReplySuccess}, nil
}

// SendStreamAndReceiveStream implements Pods by returning an empty stream.
func (NoopPods) SendStreamAndReceiveStream(context.Context, PodAddress, *Stream[BinaryMessage]) (*Stream[BinaryReply], error) {
	return EmptyStream[BinaryReply](), nil
}

// SendFireAndForget implements FireAndForgetPods as a no-op.
func (NoopPods) SendFireAndForget(context.Context, PodAddress, BinaryMessage) error { return nil }

// NoopPodsHealth considers all pods alive.
type NoopPodsHealth struct{}

// IsAlive always returns true.
func (NoopPodsHealth) IsAlive(context.Context, Pod) bool { return true }

// PingPodsHealth checks pod liveness by pinging it directly via Pods.
type PingPodsHealth struct {
	Pods Pods
}

// IsAlive reports whether Pods.Ping succeeds for pod.
func (h PingPodsHealth) IsAlive(ctx context.Context, pod Pod) bool {
	if h.Pods == nil {
		return false
	}
	return h.Pods.Ping(ctx, pod.Address) == nil
}

// LocalShardManagerClient mocks ShardManagerClient for single-pod local testing,
// assigning all shards 1..NumberOfShards to the local pod.
type LocalShardManagerClient struct {
	pod       PodAddress
	numShards int
}

// NewLocalShardManagerClient creates a single-pod ShardManagerClient.
func NewLocalShardManagerClient(cfg Config) *LocalShardManagerClient {
	return &LocalShardManagerClient{
		pod:       cfg.SelfAddress(),
		numShards: cfg.NumberOfShards,
	}
}

// Register implements ShardManagerClient as a no-op.
func (c *LocalShardManagerClient) Register(context.Context, PodAddress, Role) error { return nil }

// Unregister implements ShardManagerClient as a no-op.
func (c *LocalShardManagerClient) Unregister(context.Context, PodAddress) error { return nil }

// NotifyUnhealthyPod implements ShardManagerClient as a no-op.
func (c *LocalShardManagerClient) NotifyUnhealthyPod(context.Context, PodAddress) error { return nil }

// GetAssignments assigns all shards 1..NumberOfShards to the local pod.
func (c *LocalShardManagerClient) GetAssignments(context.Context, Role) (map[ShardID]*PodAddress, error) {
	out := make(map[ShardID]*PodAddress, c.numShards)
	for i := 1; i <= c.numShards; i++ {
		cp := c.pod
		out[ShardID(i)] = &cp
	}
	return out, nil
}

// LocalPods delivers all messages directly to an in-process Sharding instance.
type LocalPods struct {
	mu       sync.RWMutex
	sharding *Sharding
}

// NewLocalPods creates an unattached LocalPods; call Bind once Sharding is constructed.
func NewLocalPods() *LocalPods {
	return &LocalPods{}
}

// Bind attaches the local Sharding target.
func (p *LocalPods) Bind(s *Sharding) {
	p.mu.Lock()
	p.sharding = s
	p.mu.Unlock()
}

func (p *LocalPods) target() *Sharding {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.sharding
}

// AssignShards implements Pods as a no-op.
func (p *LocalPods) AssignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }

// UnassignShards implements Pods as a no-op.
func (p *LocalPods) UnassignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }

// Ping implements Pods as a no-op.
func (p *LocalPods) Ping(context.Context, PodAddress) error { return nil }

// SendMessage dispatches msg directly to the bound local Sharding instance.
func (p *LocalPods) SendMessage(ctx context.Context, _ PodAddress, msg BinaryMessage) (BinaryReply, error) {
	return p.target().HandleSend(ctx, msg)
}

// SendStream dispatches msgs directly to the bound local Sharding instance.
func (p *LocalPods) SendStream(ctx context.Context, _ PodAddress, msgs *Stream[BinaryMessage]) (BinaryReply, error) {
	return p.target().HandleSendStream(ctx, msgs)
}

// SendStreamAndReceiveStream dispatches msgs directly to the bound local Sharding instance.
func (p *LocalPods) SendStreamAndReceiveStream(ctx context.Context, _ PodAddress, msgs *Stream[BinaryMessage]) (*Stream[BinaryReply], error) {
	return p.target().HandleSendStreamAndReceiveStream(ctx, msgs)
}

// SendFireAndForget dispatches msg directly to the bound local Sharding instance and ignores the reply.
func (p *LocalPods) SendFireAndForget(ctx context.Context, _ PodAddress, msg BinaryMessage) error {
	_, err := p.target().HandleSend(ctx, msg)
	return err
}

// NewLocalSharding builds a single-pod Sharding instance wired with LocalPods,
// LocalShardManagerClient, and the provided Storage (or MemoryStorage if nil).
func NewLocalSharding(ctx context.Context, cfg Config, storage Storage) (*Sharding, error) {
	if storage == nil {
		storage = NewMemoryStorage()
	}
	lp := NewLocalPods()
	mgrClient := NewLocalShardManagerClient(cfg)
	s, err := New(ctx, cfg, storage, lp, mgrClient)
	if err != nil {
		return nil, err
	}
	lp.Bind(s)
	return s, nil
}
