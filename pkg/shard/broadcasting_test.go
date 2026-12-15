package shard_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/espen7/shard/pkg/shard"
)

type topicMsg interface {
	isTopicMsg()
}

type pingTopicMsg struct{ Payload string }
type getHistoryTopicMsg struct{}

func (pingTopicMsg) isTopicMsg()       {}
func (getHistoryTopicMsg) isTopicMsg() {}

func newTopicCodec() *shard.JSONCodec[topicMsg] {
	c := shard.NewJSONCodec[topicMsg]()
	shard.RegisterType[topicMsg, pingTopicMsg](c, "ping")
	shard.RegisterType[topicMsg, getHistoryTopicMsg](c, "history")
	shard.RegisterType[topicMsg, []string](c, "strings")
	return c
}

type multiPodStub struct {
	mu      sync.Mutex
	targets map[shard.PodAddress]*shard.Sharding
	down    map[shard.PodAddress]bool
}

func (p *multiPodStub) AssignShards(context.Context, shard.PodAddress, shard.Role, []shard.ShardID) error {
	return nil
}
func (p *multiPodStub) UnassignShards(context.Context, shard.PodAddress, shard.Role, []shard.ShardID) error {
	return nil
}
func (p *multiPodStub) Ping(_ context.Context, pod shard.PodAddress) error {
	p.mu.Lock()
	isDown := p.down[pod]
	p.mu.Unlock()
	if isDown {
		return &shard.PodUnavailableError{Pod: pod}
	}
	return nil
}
func (p *multiPodStub) SendMessage(ctx context.Context, pod shard.PodAddress, msg shard.BinaryMessage) (shard.BinaryReply, error) {
	p.mu.Lock()
	isDown := p.down[pod]
	target := p.targets[pod]
	p.mu.Unlock()
	if isDown || target == nil {
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: pod}
	}
	return target.HandleSend(ctx, msg)
}
func (p *multiPodStub) SendStream(ctx context.Context, pod shard.PodAddress, msgs *shard.Stream[shard.BinaryMessage]) (shard.BinaryReply, error) {
	p.mu.Lock()
	isDown := p.down[pod]
	target := p.targets[pod]
	p.mu.Unlock()
	if isDown || target == nil {
		return shard.BinaryReply{}, &shard.PodUnavailableError{Pod: pod}
	}
	return target.HandleSendStream(ctx, msgs)
}
func (p *multiPodStub) SendStreamAndReceiveStream(ctx context.Context, pod shard.PodAddress, msgs *shard.Stream[shard.BinaryMessage]) (*shard.Stream[shard.BinaryReply], error) {
	p.mu.Lock()
	isDown := p.down[pod]
	target := p.targets[pod]
	p.mu.Unlock()
	if isDown || target == nil {
		return nil, &shard.PodUnavailableError{Pod: pod}
	}
	return target.HandleSendStreamAndReceiveStream(ctx, msgs)
}

type staticManagerClient struct {
	mu          sync.Mutex
	assignments map[shard.ShardID]*shard.PodAddress
}

func (c *staticManagerClient) Register(context.Context, shard.PodAddress, shard.Role) error {
	return nil
}
func (c *staticManagerClient) Unregister(context.Context, shard.PodAddress) error         { return nil }
func (c *staticManagerClient) NotifyUnhealthyPod(context.Context, shard.PodAddress) error { return nil }
func (c *staticManagerClient) GetAssignments(context.Context, shard.Role) (map[shard.ShardID]*shard.PodAddress, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[shard.ShardID]*shard.PodAddress, len(c.assignments))
	for k, v := range c.assignments {
		if v != nil {
			cp := *v
			out[k] = &cp
		} else {
			out[k] = nil
		}
	}
	return out, nil
}

func TestBroadcasterAndMemoryStorage(t *testing.T) {
	ctx := context.Background()
	topicType := shard.NewTopicType("chat", newTopicCodec())

	t.Run("broadcasts to all pods and returns PodUnavailable when a pod is removed", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		pod1 := shard.PodAddress{Host: "pod", Port: 1}
		pod2 := shard.PodAddress{Host: "pod", Port: 2}
		mgr := &staticManagerClient{
			assignments: map[shard.ShardID]*shard.PodAddress{
				1: &pod1,
				2: &pod2,
			},
		}

		stub := &multiPodStub{
			targets: make(map[shard.PodAddress]*shard.Sharding),
			down:    make(map[shard.PodAddress]bool),
		}

		cfg1 := testConfig(false)
		cfg1.SelfHost = pod1.Host
		cfg1.ShardingPort = pod1.Port
		cfg1.NumberOfShards = 2
		cfg1.SendTimeout = 800 * time.Millisecond

		cfg2 := cfg1
		cfg2.SelfHost = pod2.Host
		cfg2.ShardingPort = pod2.Port

		s1, err := shard.New(ctx, cfg1, storage, stub, mgr)
		if err != nil {
			t.Fatalf("s1 New: %v", err)
		}
		defer func() { _ = s1.Close(ctx) }()

		s2, err := shard.New(ctx, cfg2, storage, stub, mgr)
		if err != nil {
			t.Fatalf("s2 New: %v", err)
		}
		defer func() { _ = s2.Close(ctx) }()

		stub.mu.Lock()
		stub.targets[pod1] = s1
		stub.targets[pod2] = s2
		stub.mu.Unlock()

		var received2 atomic.Int32
		registerBehavior := func(counter *atomic.Int32) shard.BehaviorFunc[topicMsg] {
			return func(_ context.Context, _ string) (shard.EntityHandler[topicMsg], func(context.Context) error, error) {
				var history []string
				return shard.EntityHandlerFunc[topicMsg](func(_ context.Context, msg topicMsg) (any, error) {
					switch m := msg.(type) {
					case pingTopicMsg:
						history = append(history, m.Payload)
						if counter != nil {
							counter.Add(1)
						}
						return nil, nil
					case getHistoryTopicMsg:
						cp := append([]string(nil), history...)
						return cp, nil
					default:
						return nil, nil
					}
				}), nil, nil
			}
		}

		unreg1, err := shard.RegisterTopic(s1, topicType, registerBehavior(nil))
		if err != nil {
			t.Fatalf("RegisterTopic s1: %v", err)
		}
		defer unreg1()

		unreg2, err := shard.RegisterTopic(s2, topicType, registerBehavior(&received2))
		if err != nil {
			t.Fatalf("RegisterTopic s2: %v", err)
		}
		defer unreg2()

		bc := shard.NewBroadcaster(s1, topicType)
		bc.BroadcastDiscard(ctx, "room-1", pingTopicMsg{Payload: "hello"})

		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) && received2.Load() == 0 {
			time.Sleep(10 * time.Millisecond)
		}

		res := shard.Broadcast[topicMsg, []string](ctx, bc, "room-1", getHistoryTopicMsg{})
		if len(res) != 2 {
			t.Fatalf("expected 2 pod results, got %d", len(res))
		}
		for addr, r := range res {
			if r.Err != nil || len(r.Value) != 1 || r.Value[0] != "hello" {
				t.Fatalf("unexpected broadcast result for %s: %+v", addr, r)
			}
		}

		// Mark pod2 down and remove it from storage assignments so trySendPod stops retrying and reports PodUnavailable.
		stub.mu.Lock()
		stub.down[pod2] = true
		stub.mu.Unlock()
		_ = storage.SaveAssignments(ctx, shard.DefaultRole, map[shard.ShardID]*shard.PodAddress{
			1: &pod1,
			2: &pod1,
		})

		res2 := shard.Broadcast[topicMsg, []string](ctx, bc, "room-1", getHistoryTopicMsg{})
		if res2[pod1].Err != nil {
			t.Fatalf("expected pod1 to succeed, got %v", res2[pod1].Err)
		}
		if !errors.Is(res2[pod2].Err, shard.ErrPodUnavailable) {
			t.Fatalf("expected pod2 ErrPodUnavailable, got %v", res2[pod2].Err)
		}
	})

	t.Run("pod encode/decode preserves spaces and percent signs", func(t *testing.T) {
		p := shard.Pod{
			Address: shard.PodAddress{Host: "10.0.0.1", Port: 54321},
			Version: "1.0.0 alpha%2",
			Role:    "worker",
		}
		enc := shard.EncodePodValue(p)
		dec, ok := shard.DecodePodValue(p.Address, enc)
		if !ok || dec != p {
			t.Fatalf("Pod encode/decode mismatch: encoded=%q decoded=%+v (ok=%v)", enc, dec, ok)
		}
	})
}
