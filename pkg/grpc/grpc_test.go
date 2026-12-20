package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

type rpcMsg interface {
	isRPCMsg()
}

type echoReq struct{ Text string }
type sumStreamReq struct{ Count int }
type duplexUpperReq struct{}
type failReq struct{ Msg string }

func (echoReq) isRPCMsg()        {}
func (sumStreamReq) isRPCMsg()   {}
func (duplexUpperReq) isRPCMsg() {}
func (failReq) isRPCMsg()        {}

type rpcErr struct{ Reason string }

func (e *rpcErr) Error() string { return e.Reason }

func newRPCCodec() *shard.JSONCodec[rpcMsg] {
	c := shard.NewJSONCodec[rpcMsg]()
	shard.RegisterType[rpcMsg, echoReq](c, "echo")
	shard.RegisterType[rpcMsg, sumStreamReq](c, "sumStream")
	shard.RegisterType[rpcMsg, duplexUpperReq](c, "duplexUpper")
	shard.RegisterType[rpcMsg, failReq](c, "fail")
	shard.RegisterType[rpcMsg, string](c, "string")
	shard.RegisterType[rpcMsg, int](c, "int")
	shard.RegisterError[rpcMsg, *rpcErr](c, "rpcErr")
	return c
}

func listenTCP(t *testing.T) (net.Listener, shard.PodAddress) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	host, portStr, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse port: %v", err)
	}
	return lis, shard.PodAddress{Host: host, Port: port}
}

func TestGrpcTransportAndManager(t *testing.T) {
	ctx := context.Background()
	entityType := shard.NewEntityType("rpc-entity", newRPCCodec())

	t.Run("end-to-end unary, client stream, server stream, duplex, and role check", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		grpcPods := shardgrpc.NewPods(shardgrpc.DefaultConfig())
		defer func() { _ = grpcPods.Close() }()

		mgrLis, mgrAddr := listenTCP(t)
		mgrCfg := manager.DefaultConfig()
		mgrCfg.NumberOfShards = func(shard.Role) int { return 8 }
		mgrCfg.RebalanceInterval = 50 * time.Millisecond
		mgrCfg.RebalanceRetryInterval = 30 * time.Millisecond
		mgrCfg.PingTimeout = 500 * time.Millisecond
		mgrCfg.PodHealthCheckInterval = time.Hour

		mgr, err := manager.Start(ctx, mgrCfg, storage, grpcPods, shard.PingPodsHealth{Pods: grpcPods})
		if err != nil {
			t.Fatalf("manager.Start: %v", err)
		}
		mgrSrv := shardgrpc.NewManagerServer(mgr, shardgrpc.DefaultConfig())
		mgrDone := make(chan error, 1)
		go func() { mgrDone <- mgrSrv.Serve(mgrLis) }()
		defer func() {
			mgrSrv.GracefulStop(ctx)
			<-mgrDone
			_ = mgr.Close(ctx)
		}()

		podLis, podAddr := listenTCP(t)
		mgrClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", 5*time.Second, shardgrpc.DefaultConfig())
		if err != nil {
			t.Fatalf("NewManagerClient: %v", err)
		}
		defer func() { _ = mgrClient.Close() }()

		podCfg := shard.DefaultConfig()
		podCfg.SelfHost = podAddr.Host
		podCfg.ShardingPort = podAddr.Port
		podCfg.NumberOfShards = 8
		podCfg.RefreshAssignmentsRetryInterval = 30 * time.Millisecond
		podCfg.EntityTerminationTimeout = 200 * time.Millisecond

		sharding, err := shard.New(ctx, podCfg, storage, grpcPods, mgrClient)
		if err != nil {
			t.Fatalf("shard.New: %v", err)
		}
		defer func() { _ = sharding.Close(ctx) }()

		unreg, err := shard.RegisterEntity(sharding, entityType, func(_ context.Context, _ string) (shard.EntityHandler[rpcMsg], func(context.Context) error, error) {
			return shard.EntityHandlerFunc[rpcMsg](func(_ context.Context, msg rpcMsg) (any, error) {
				switch m := msg.(type) {
				case echoReq:
					return "hi:" + m.Text, nil
				case failReq:
					return nil, &rpcErr{Reason: m.Msg}
				case sumStreamReq:
					return shard.Streamed[int]{
						Run: func(_ context.Context, emit func(int) error) error {
							for i := 1; i <= m.Count; i++ {
								if err := emit(i); err != nil {
									return err
								}
							}
							return nil
						},
					}, nil
				case duplexUpperReq:
					return shard.Duplex[string, string]{
						Run: func(sc context.Context, in *shard.Stream[string], emit func(string) error) error {
							for v, err := range in.All(sc) {
								if err != nil {
									return err
								}
								if err := emit("[" + v + "]"); err != nil {
									return err
								}
							}
							return nil
						},
					}, nil
				default:
					return nil, nil
				}
			}), nil, nil
		})
		if err != nil {
			t.Fatalf("RegisterEntity: %v", err)
		}
		defer unreg()

		podSrv := shardgrpc.NewShardingServer(sharding, shardgrpc.DefaultConfig())
		podDone := make(chan error, 1)
		go func() { podDone <- podSrv.Serve(podLis) }()
		defer func() {
			podSrv.GracefulStop(ctx)
			<-podDone
		}()

		if err := sharding.Register(ctx); err != nil {
			t.Fatalf("sharding.Register: %v", err)
		}

		// Wait until all 8 shards are assigned to podAddr.
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if len(sharding.ThisPodAssignments()) == 8 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if len(sharding.ThisPodAssignments()) != 8 {
			t.Fatalf("expected 8 shards assigned, got %v", sharding.ThisPodAssignments())
		}

		// Verify role mismatch returns FailedPrecondition.
		roleErr := grpcPods.AssignShards(ctx, podAddr, shard.Role("other-role"), []shard.ShardID{1})
		if status.Code(roleErr) != codes.FailedPrecondition {
			t.Fatalf("expected FailedPrecondition on mismatched role, got %v", roleErr)
		}

		// Client pod with SimulateRemotePods-equivalent: force remote gRPC roundtrips via a second client Sharding or direct Messenger on a non-owning address.
		// Here we stand up a thin caller pod that only sends messages over gRPC without hosting shards.
		callerCfg := podCfg
		callerCfg.ShardingPort = podAddr.Port + 10000 // distinct address so isLocal() is false
		caller, err := shard.New(ctx, callerCfg, storage, grpcPods, mgrClient)
		if err != nil {
			t.Fatalf("caller shard.New: %v", err)
		}
		defer func() { _ = caller.Close(ctx) }()

		m := shard.NewMessenger(caller, entityType)

		// Unary over gRPC
		got, err := shard.Send[rpcMsg, string](ctx, m, "ent-1", echoReq{Text: "grpc"})
		if err != nil || got != "hi:grpc" {
			t.Fatalf("unary Send over gRPC = %q (err=%v)", got, err)
		}

		// Typed error over gRPC
		_, err = shard.Send[rpcMsg, string](ctx, m, "ent-1", failReq{Msg: "boom"})
		var re *rpcErr
		if !errors.As(err, &re) || re.Reason != "boom" {
			t.Fatalf("expected *rpcErr{Reason:boom}, got %v", err)
		}

		// SendStream over gRPC
		if err := m.SendStream(ctx, "ent-1", shard.StreamFromSlice([]rpcMsg{echoReq{Text: "a"}, echoReq{Text: "b"}})); err != nil {
			t.Fatalf("SendStream over gRPC: %v", err)
		}

		// Server streaming over gRPC
		rs, err := shard.OpenStream[rpcMsg, int](ctx, m, "ent-1", sumStreamReq{Count: 3})
		if err != nil {
			t.Fatalf("OpenStream over gRPC: %v", err)
		}
		var nums []int
		for v, iterErr := range rs.All(ctx) {
			if iterErr != nil {
				t.Fatalf("stream error: %v", iterErr)
			}
			nums = append(nums, v)
		}
		if len(nums) != 3 || nums[2] != 3 {
			t.Fatalf("unexpected stream elements over gRPC: %v", nums)
		}

		// Bidi duplex streaming over gRPC
		ds, err := shard.OpenDuplex[rpcMsg, string, string](ctx, m, "ent-1", duplexUpperReq{}, shard.StreamFromSlice([]string{"x", "y"}))
		if err != nil {
			t.Fatalf("OpenDuplex over gRPC: %v", err)
		}
		var out []string
		for v, iterErr := range ds.All(ctx) {
			if iterErr != nil {
				t.Fatalf("duplex error: %v", iterErr)
			}
			out = append(out, v)
		}
		if len(out) != 2 || out[0] != "[x]" || out[1] != "[y]" {
			t.Fatalf("unexpected duplex elements over gRPC: %v", out)
		}

		// Health & ShardingEvents check on ManagerServer.
		conn, err := grpc.NewClient(mgrAddr.String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatalf("dial manager: %v", err)
		}
		defer func() { _ = conn.Close() }()

		hc := grpc_health_v1.NewHealthClient(conn)
		hr, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if err != nil || hr.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
			t.Fatalf("expected SERVING health status, got %+v (err=%v)", hr, err)
		}

		evCtx, evCancel := context.WithCancel(ctx)
		defer evCancel()
		evClient := shardpb.NewShardManagerServiceClient(conn)
		evStream, err := evClient.GetShardingEvents(evCtx, &shardpb.GetShardingEventsRequest{})
		if err != nil {
			t.Fatalf("GetShardingEvents: %v", err)
		}
		if err := sharding.Unregister(ctx); err != nil {
			t.Fatalf("sharding.Unregister: %v", err)
		}
		ev, err := evStream.Recv()
		if err != nil || ev.GetPodUnregistered() == nil {
			t.Fatalf("expected PodUnregistered event, got %+v (err=%v)", ev, err)
		}
	})

	t.Run("auth interceptor rejects unauthorized calls and allows authorized calls", func(t *testing.T) {
		storage := shard.NewMemoryStorage()
		defer storage.Close()

		const authHeader = "authorization"
		const validToken = "Bearer secret"

		serverAuth := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			md, ok := metadata.FromIncomingContext(ctx)
			if !ok || len(md.Get(authHeader)) == 0 || md.Get(authHeader)[0] != validToken {
				return nil, status.Error(codes.Unauthenticated, "missing or invalid token")
			}
			return handler(ctx, req)
		}

		srvCfg := shardgrpc.DefaultConfig()
		srvCfg.UnaryServerInterceptors = []grpc.UnaryServerInterceptor{serverAuth}

		mgrLis, mgrAddr := listenTCP(t)
		mgr, err := manager.Start(ctx, manager.DefaultConfig(), storage, shard.NoopPods{}, shard.NoopPodsHealth{})
		if err != nil {
			t.Fatalf("manager.Start: %v", err)
		}
		mgrSrv := shardgrpc.NewManagerServer(mgr, srvCfg)
		go func() { _ = mgrSrv.Serve(mgrLis) }()
		defer func() {
			mgrSrv.GracefulStop(ctx)
			_ = mgr.Close(ctx)
		}()

		// Unauthenticated client fails with Unauthenticated.
		unauthClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", time.Second, shardgrpc.DefaultConfig())
		if err != nil {
			t.Fatalf("NewManagerClient: %v", err)
		}
		defer func() { _ = unauthClient.Close() }()
		if _, err := unauthClient.GetAssignments(ctx, shard.DefaultRole); status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated, got %v", err)
		}

		// Authenticated client succeeds.
		clientCfg := shardgrpc.DefaultConfig()
		clientCfg.UnaryClientInterceptors = []grpc.UnaryClientInterceptor{
			func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
				ctx = metadata.AppendToOutgoingContext(ctx, authHeader, validToken)
				return invoker(ctx, method, req, reply, cc, opts...)
			},
		}
		authClient, err := shardgrpc.NewManagerClient(mgrAddr.String(), "1.0.0", time.Second, clientCfg)
		if err != nil {
			t.Fatalf("NewManagerClient auth: %v", err)
		}
		defer func() { _ = authClient.Close() }()
		if _, err := authClient.GetAssignments(ctx, shard.DefaultRole); err != nil {
			t.Fatalf("expected authenticated GetAssignments to succeed, got %v", err)
		}
	})

	t.Run("unreachable pod maps to PodUnavailableError", func(t *testing.T) {
		grpcPods := shardgrpc.NewPods(shardgrpc.DefaultConfig())
		defer func() { _ = grpcPods.Close() }()

		// Bind and immediately close to guarantee an unused port.
		lis, addr := listenTCP(t)
		_ = lis.Close()

		reqCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		err := grpcPods.Ping(reqCtx, addr)
		if !errors.Is(err, shard.ErrPodUnavailable) {
			t.Fatalf("expected ErrPodUnavailable for closed port %s, got %v", addr, err)
		}
		_ = fmt.Sprint(err)
	})
}
