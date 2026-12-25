package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

type batchTestEnv struct {
	storage   *shard.MemoryStorage
	pods      *shardgrpc.GrpcPods
	mgr       *manager.ShardManager
	mgrSrv    *shardgrpc.ManagerServer
	mgrDone   chan struct{}
	mgrClient *shardgrpc.ManagerClient
	podSrv    *shardgrpc.ShardingServer
	podDone   chan struct{}
	podAddr   shard.PodAddress
	target    *shard.Sharding
	caller    *shard.Sharding
	unreg     func()
}

func startBatchEnv(
	t *testing.T,
	grpcCfg shardgrpc.Config,
	typeKey *shard.EntityTypeKey[rpcMsg],
	behavior shard.BehaviorFunc[rpcMsg],
	opts ...shard.EntityOptions[rpcMsg],
) *batchTestEnv {
	t.Helper()
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	storage := shard.NewMemoryStorage()
	pods := shardgrpc.NewPods(grpcCfg)

	mgrLis, mgrAddr := listenTCP(t)
	mgrCfg := manager.DefaultConfig()
	mgrCfg.NumberOfShards = func(shard.Role) int { return 16 }
	mgrCfg.RebalanceInterval = 50 * time.Millisecond
	mgrCfg.RebalanceRetryInterval = 30 * time.Millisecond
	mgrCfg.PodHealthCheckInterval = time.Hour
	mgrCfg.Logger = quiet
	mgr, err := manager.Start(ctx, mgrCfg, storage, pods, shard.PingPodsHealth{Pods: pods})
	if err != nil {
		t.Fatalf("manager.Start: %v", err)
	}
	mgrSrv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	mgrDone := make(chan struct{})
	go func() {
		defer close(mgrDone)
		_ = mgrSrv.Serve(mgrLis)
	}()

	podLis, podAddr := listenTCP(t)
	mgrClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", 5*time.Second, grpcCfg)
	if err != nil {
		t.Fatalf("NewManagerClient: %v", err)
	}

	podCfg := shard.DefaultConfig()
	podCfg.SelfHost = podAddr.Host
	podCfg.ShardingPort = podAddr.Port
	podCfg.NumberOfShards = 16
	podCfg.RefreshAssignmentsRetryInterval = 30 * time.Millisecond
	podCfg.EntityTerminationTimeout = 200 * time.Millisecond
	podCfg.Logger = quiet
	target, err := shard.New(ctx, podCfg, storage, pods, mgrClient)
	if err != nil {
		t.Fatalf("shard.New target: %v", err)
	}
	unreg, err := shard.RegisterEntity(target, typeKey, behavior, opts...)
	if err != nil {
		t.Fatalf("RegisterEntity: %v", err)
	}

	podSrv := shardgrpc.NewShardingServer(target, grpcCfg)
	podDone := make(chan struct{})
	go func() {
		defer close(podDone)
		_ = podSrv.Serve(podLis)
	}()

	if err := target.Register(ctx); err != nil {
		t.Fatalf("target.Register: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && len(target.ThisPodAssignments()) < 16 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := len(target.ThisPodAssignments()); got < 16 {
		t.Fatalf("timed out waiting for shards: got %d", got)
	}

	callerCfg := podCfg
	callerCfg.ShardingPort = podAddr.Port + 1
	if callerCfg.ShardingPort > 65535 {
		callerCfg.ShardingPort = podAddr.Port - 1
	}
	caller, err := shard.New(ctx, callerCfg, storage, pods, mgrClient)
	if err != nil {
		t.Fatalf("shard.New caller: %v", err)
	}

	env := &batchTestEnv{
		storage:   storage,
		pods:      pods,
		mgr:       mgr,
		mgrSrv:    mgrSrv,
		mgrDone:   mgrDone,
		mgrClient: mgrClient,
		podSrv:    podSrv,
		podDone:   podDone,
		podAddr:   podAddr,
		target:    target,
		caller:    caller,
		unreg:     unreg,
	}
	t.Cleanup(func() {
		_ = caller.Close(ctx)
		if env.podSrv != nil {
			env.podSrv.GracefulStop(ctx)
			<-env.podDone
		}
		unreg()
		_ = target.Close(ctx)
		_ = mgrClient.Close()
		mgrSrv.GracefulStop(ctx)
		<-mgrDone
		_ = mgr.Close(ctx)
		_ = pods.Close()
		storage.Close()
	})
	return env
}

func TestBatchStreamAskDiscardAndTell(t *testing.T) {
	ctx := context.Background()
	entityKey := shard.NewEntityTypeKey("batch-entity", newRPCCodec())

	var mu sync.Mutex
	received := make(map[string][]string)

	env := startBatchEnv(t, shardgrpc.DefaultConfig(), entityKey, func(_ context.Context, id string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			switch m := msg.(type) {
			case echoReq:
				mu.Lock()
				received[id] = append(received[id], m.Text)
				mu.Unlock()
				return m.Text, nil
			case failReq:
				return nil, &rpcErr{Reason: m.Msg}
			default:
				return "", nil
			}
		}), nil, nil
	})

	ref1 := shard.EntityRefFor(env.caller, entityKey, "e-1")
	refOrd := shard.EntityRefFor(env.caller, entityKey, "e-ord")

	// Ask (expects reply) + business failure.
	got, err := shard.Ask[rpcMsg, string](ctx, ref1, echoReq{Text: "hello"})
	if err != nil || got != "hello" {
		t.Fatalf("Ask = (%q, %v), want (hello, nil)", got, err)
	}
	_, err = shard.Ask[rpcMsg, string](ctx, ref1, failReq{Msg: "boom"})
	var bizErr *rpcErr
	if !errors.As(err, &bizErr) || bizErr.Reason != "boom" {
		t.Fatalf("Ask failReq err = %v, want *rpcErr(boom)", err)
	}

	// Tell (fire-and-forget) + TellAck (enqueue ACK) ordering.
	const total = 50
	for i := range total {
		text := fmt.Sprintf("tell-%d", i)
		if err := refOrd.Tell(ctx, echoReq{Text: text}); err != nil {
			t.Fatalf("Tell(%s): %v", text, err)
		}
	}
	if err := refOrd.TellAck(ctx, echoReq{Text: "ack-last"}); err != nil {
		t.Fatalf("TellAck: %v", err)
	}
	// Sync barrier via Ask ensures all prior messages on the entity mailbox completed.
	if _, err := shard.Ask[rpcMsg, string](ctx, refOrd, echoReq{Text: "barrier"}); err != nil {
		t.Fatalf("barrier Ask: %v", err)
	}

	mu.Lock()
	msgs := append([]string(nil), received["e-ord"]...)
	mu.Unlock()

	if len(msgs) != total+2 {
		t.Fatalf("received %d messages, want %d", len(msgs), total+2)
	}
	for i := range total {
		want := fmt.Sprintf("tell-%d", i)
		if msgs[i] != want {
			t.Fatalf("msg[%d] = %q, want %q", i, msgs[i], want)
		}
	}
	if msgs[total] != "ack-last" || msgs[total+1] != "barrier" {
		t.Fatalf("tail = %v, want [ack-last barrier]", msgs[total:])
	}

	// Unregistered entity type returns ReplyDefect over SendBatch.
	defectReply, err := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
		EntityID:     "e-1",
		EntityType:   "missing-type",
		ExpectsReply: false,
	})
	if err != nil {
		t.Fatalf("SendMessage missing-type err: %v", err)
	}
	if defectReply.Kind != shard.ReplyDefect {
		t.Fatalf("missing-type reply.Kind = %v, want ReplyDefect", defectReply.Kind)
	}

	// Unassigned shard returns ReplyEntityNotManagedByThisPod over SendBatch.
	unmanagedID := "e-unmanaged"
	env.target.HandleUnassign(ctx, []shard.ShardID{entityKey.ShardID(unmanagedID, 16)})
	unmanagedBody, err := entityKey.Codec().EncodeMessage(echoReq{Text: "hi"})
	if err != nil {
		t.Fatalf("encode unmanaged: %v", err)
	}
	reply, err := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
		EntityID:     unmanagedID,
		EntityType:   entityKey.Name(),
		Body:         unmanagedBody,
		ExpectsReply: false,
	})
	if err != nil {
		t.Fatalf("SendMessage unmanaged err: %v", err)
	}
	if reply.Kind != shard.ReplyEntityNotManagedByThisPod {
		t.Fatalf("reply.Kind = %v, want ReplyEntityNotManagedByThisPod", reply.Kind)
	}
}

func TestBatchStreamMailboxFull(t *testing.T) {
	ctx := context.Background()
	entityKey := shard.NewEntityTypeKey("batch-full", newRPCCodec())
	release := make(chan struct{})
	var releaseOnce sync.Once
	closeRelease := func() { releaseOnce.Do(func() { close(release) }) }
	defer closeRelease()
	started := make(chan struct{}, 1)

	opt := shard.DefaultEntityOptions[rpcMsg]()
	opt.MailboxCapacity = 1

	env := startBatchEnv(t, shardgrpc.DefaultConfig(), entityKey, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok && m.Text == "block" {
				select {
				case started <- struct{}{}:
				default:
				}
				<-release
				return "unblocked", nil
			}
			return "ok", nil
		}), nil, nil
	}, opt)

	body, err := entityKey.Codec().EncodeMessage(echoReq{Text: "fill"})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	blockBody, err := entityKey.Codec().EncodeMessage(echoReq{Text: "block"})
	if err != nil {
		t.Fatalf("encode block: %v", err)
	}

	askDone := make(chan error, 1)
	go func() {
		_, askErr := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
			EntityID:     "full-1",
			EntityType:   entityKey.Name(),
			Body:         blockBody,
			ExpectsReply: true,
		})
		askDone <- askErr
	}()
	<-started

	// With MailboxCapacity=1 and the blocking Ask active, pending==1 so the next message returns ReplyMailboxFull.
	r, err := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
		EntityID:     "full-1",
		EntityType:   entityKey.Name(),
		Body:         body,
		ExpectsReply: false,
	})
	if err != nil {
		t.Fatalf("overflow send err: %v", err)
	}
	if r.Kind != shard.ReplyMailboxFull {
		t.Fatalf("overflow kind = %v, want ReplyMailboxFull", r.Kind)
	}

	closeRelease()
	if err := <-askDone; err != nil {
		t.Fatalf("blocked ask err: %v", err)
	}
}

func TestBatchMultiStreamPreservesEntityOrder(t *testing.T) {
	ctx := context.Background()
	entityKey := shard.NewEntityTypeKey("batch-multi", newRPCCodec())

	var mu sync.Mutex
	received := make(map[string][]string)

	cfg := shardgrpc.DefaultConfig()
	cfg.BatchStreamCount = 4

	env := startBatchEnv(t, cfg, entityKey, func(_ context.Context, id string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok {
				mu.Lock()
				received[id] = append(received[id], m.Text)
				mu.Unlock()
				return m.Text, nil
			}
			return "", nil
		}), nil, nil
	})

	const entities = 8
	const perEntity = 25

	for e := range entities {
		id := fmt.Sprintf("ent-%d", e)
		ref := shard.EntityRefFor(env.caller, entityKey, id)
		for i := range perEntity {
			if err := ref.Tell(ctx, echoReq{Text: fmt.Sprintf("%d", i)}); err != nil {
				t.Fatalf("Tell(%s, %d): %v", id, i, err)
			}
		}
	}
	for e := range entities {
		id := fmt.Sprintf("ent-%d", e)
		ref := shard.EntityRefFor(env.caller, entityKey, id)
		if _, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "done"}); err != nil {
			t.Fatalf("barrier %s: %v", id, err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	for e := range entities {
		id := fmt.Sprintf("ent-%d", e)
		got := received[id]
		if len(got) != perEntity+1 {
			t.Fatalf("%s received %d, want %d", id, len(got), perEntity+1)
		}
		for i := range perEntity {
			want := fmt.Sprintf("%d", i)
			if got[i] != want {
				t.Fatalf("%s[%d] = %q, want %q", id, i, got[i], want)
			}
		}
	}
}

type legacyUnaryOnlyServer struct {
	shardpb.UnimplementedShardingServiceServer
	unaryCalls atomic.Int64
}

func (s *legacyUnaryOnlyServer) Send(_ context.Context, msg *shardpb.BinaryMessage) (*shardpb.SendResponse, error) {
	s.unaryCalls.Add(1)
	return &shardpb.SendResponse{
		Reply: &shardpb.SendResponse_Success_{
			Success: &shardpb.SendResponse_Success{Body: msg.GetBody()},
		},
	}, nil
}

func TestBatchFallbackOnUnimplemented(t *testing.T) {
	ctx := context.Background()
	lis, addr := listenTCP(t)
	legacy := &legacyUnaryOnlyServer{}
	srv := grpc.NewServer()
	shardpb.RegisterShardingServiceServer(srv, legacy)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(lis)
	}()
	defer func() {
		srv.GracefulStop()
		<-done
	}()

	pods := shardgrpc.NewPods(shardgrpc.DefaultConfig())
	defer func() { _ = pods.Close() }()

	// First call hits Unimplemented on SendBatch and transparently falls back to unary Send.
	reply, err := pods.SendMessage(ctx, addr, shard.BinaryMessage{
		EntityID:     "e1",
		EntityType:   "t1",
		Body:         []byte("payload-1"),
		ExpectsReply: true,
	})
	if err != nil {
		t.Fatalf("first SendMessage err: %v", err)
	}
	if reply.Kind != shard.ReplySuccess || string(reply.Body) != "payload-1" {
		t.Fatalf("first reply = (%v, %q), want (Success, payload-1)", reply.Kind, string(reply.Body))
	}

	// Second call should go directly to unary Send without retrying SendBatch.
	reply2, err := pods.SendMessage(ctx, addr, shard.BinaryMessage{
		EntityID:     "e1",
		EntityType:   "t1",
		Body:         []byte("payload-2"),
		ExpectsReply: true,
	})
	if err != nil {
		t.Fatalf("second SendMessage err: %v", err)
	}
	if reply2.Kind != shard.ReplySuccess || string(reply2.Body) != "payload-2" {
		t.Fatalf("second reply = (%v, %q), want (Success, payload-2)", reply2.Kind, string(reply2.Body))
	}
	if err := pods.SendFireAndForget(ctx, addr, shard.BinaryMessage{
		EntityID:   "e1",
		EntityType: "t1",
		Body:       []byte("payload-3"),
	}); err != nil {
		t.Fatalf("SendFireAndForget fallback err: %v", err)
	}
	if got := legacy.unaryCalls.Load(); got != 3 {
		t.Fatalf("unaryCalls = %d, want 3", got)
	}
}

func TestBatchStreamDisconnectAndReconnect(t *testing.T) {
	ctx := context.Background()
	entityKey := shard.NewEntityTypeKey("batch-reconnect", newRPCCodec())
	inFlight := make(chan struct{}, 1)
	release := make(chan struct{})

	env := startBatchEnv(t, shardgrpc.DefaultConfig(), entityKey, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(c context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok && m.Text == "hang" {
				select {
				case inFlight <- struct{}{}:
				default:
				}
				select {
				case <-release:
					return "done", nil
				case <-c.Done():
					return nil, c.Err()
				}
			}
			return "ok", nil
		}), nil, nil
	})
	defer close(release)

	body, err := entityKey.Codec().EncodeMessage(echoReq{Text: "ok"})
	if err != nil {
		t.Fatalf("encode ok: %v", err)
	}
	hangBody, err := entityKey.Codec().EncodeMessage(echoReq{Text: "hang"})
	if err != nil {
		t.Fatalf("encode hang: %v", err)
	}

	// Warm up stream.
	r, err := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
		EntityID:     "rc-1",
		EntityType:   entityKey.Name(),
		Body:         body,
		ExpectsReply: true,
	})
	if err != nil || r.Kind != shard.ReplySuccess {
		t.Fatalf("warmup failed: (%v, %v)", r.Kind, err)
	}

	// Start an in-flight Ask then forcefully stop the server.
	askErrCh := make(chan error, 1)
	go func() {
		_, askErr := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
			EntityID:     "rc-1",
			EntityType:   entityKey.Name(),
			Body:         hangBody,
			ExpectsReply: true,
		})
		askErrCh <- askErr
	}()
	<-inFlight

	env.podSrv.GracefulStop(ctx)
	<-env.podDone
	env.podSrv = nil

	select {
	case askErr := <-askErrCh:
		var pu *shard.PodUnavailableError
		if !errors.As(askErr, &pu) {
			t.Fatalf("in-flight err = %v, want *shard.PodUnavailableError", askErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight Ask did not fail promptly after server stop")
	}

	// Restart a new ShardingServer on the same address; client stream must reconnect.
	lis, err := net.Listen("tcp", env.podAddr.String())
	if err != nil {
		t.Fatalf("re-listen %s: %v", env.podAddr, err)
	}
	newSrv := shardgrpc.NewShardingServer(env.target, shardgrpc.DefaultConfig())
	newDone := make(chan struct{})
	go func() {
		defer close(newDone)
		_ = newSrv.Serve(lis)
	}()
	env.podSrv = newSrv
	env.podDone = newDone

	var reconnected bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r2, sendErr := env.pods.SendMessage(ctx, env.podAddr, shard.BinaryMessage{
			EntityID:     "rc-2",
			EntityType:   entityKey.Name(),
			Body:         body,
			ExpectsReply: true,
		})
		if sendErr == nil && r2.Kind == shard.ReplySuccess {
			reconnected = true
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !reconnected {
		t.Fatal("batch stream did not reconnect after server restart")
	}
}

func TestDisableBatchStreamUsesUnary(t *testing.T) {
	ctx := context.Background()
	entityKey := shard.NewEntityTypeKey("batch-disabled", newRPCCodec())
	cfg := shardgrpc.DefaultConfig()
	cfg.DisableBatchStream = true

	env := startBatchEnv(t, cfg, entityKey, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
		return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
			if m, ok := msg.(echoReq); ok {
				return m.Text, nil
			}
			return "", nil
		}), nil, nil
	})

	ref := shard.EntityRefFor(env.caller, entityKey, "u-1")
	got, err := shard.Ask[rpcMsg, string](ctx, ref, echoReq{Text: "unary-ok"})
	if err != nil || got != "unary-ok" {
		t.Fatalf("Ask = (%q, %v), want (unary-ok, nil)", got, err)
	}
	if err := ref.Tell(ctx, echoReq{Text: "unary-tell"}); err != nil {
		t.Fatalf("Tell err: %v", err)
	}
}
