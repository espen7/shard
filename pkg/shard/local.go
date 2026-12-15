package shard

import (
	"context"
	"sync"
)

// NoopPods is a Pods implementation that does nothing and returns Defect for reply-expecting messages.
type NoopPods struct{}

func (NoopPods) AssignShards(context.Context, PodAddress, Role, []ShardID) error   { return nil }
func (NoopPods) UnassignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }
func (NoopPods) Ping(context.Context, PodAddress) error                            { return nil }
func (NoopPods) SendMessage(_ context.Context, _ PodAddress, msg BinaryMessage) (BinaryReply, error) {
	if msg.ExpectsReply {
		return BinaryReply{Kind: ReplyDefect, Message: "NoopPods sends no messages"}, nil
	}
	return BinaryReply{Kind: ReplySuccess}, nil
}
func (NoopPods) SendStream(context.Context, PodAddress, *Stream[BinaryMessage]) (BinaryReply, error) {
	return BinaryReply{Kind: ReplySuccess}, nil
}
func (NoopPods) SendStreamAndReceiveStream(context.Context, PodAddress, *Stream[BinaryMessage]) (*Stream[BinaryReply], error) {
	return EmptyStream[BinaryReply](), nil
}

// NoopPodsHealth considers all pods alive.
type NoopPodsHealth struct{}

func (NoopPodsHealth) IsAlive(context.Context, Pod) bool { return true }

// PingPodsHealth checks pod liveness by pinging it directly via Pods.
type PingPodsHealth struct {
	Pods Pods
}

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

func (c *LocalShardManagerClient) Register(context.Context, PodAddress, Role) error     { return nil }
func (c *LocalShardManagerClient) Unregister(context.Context, PodAddress) error         { return nil }
func (c *LocalShardManagerClient) NotifyUnhealthyPod(context.Context, PodAddress) error { return nil }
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

func (p *LocalPods) AssignShards(context.Context, PodAddress, Role, []ShardID) error   { return nil }
func (p *LocalPods) UnassignShards(context.Context, PodAddress, Role, []ShardID) error { return nil }
func (p *LocalPods) Ping(context.Context, PodAddress) error                            { return nil }

func (p *LocalPods) SendMessage(ctx context.Context, _ PodAddress, msg BinaryMessage) (BinaryReply, error) {
	return p.target().HandleSend(ctx, msg)
}

func (p *LocalPods) SendStream(ctx context.Context, _ PodAddress, msgs *Stream[BinaryMessage]) (BinaryReply, error) {
	return p.target().HandleSendStream(ctx, msgs)
}

func (p *LocalPods) SendStreamAndReceiveStream(ctx context.Context, _ PodAddress, msgs *Stream[BinaryMessage]) (*Stream[BinaryReply], error) {
	return p.target().HandleSendStreamAndReceiveStream(ctx, msgs)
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
