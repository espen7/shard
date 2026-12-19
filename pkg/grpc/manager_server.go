package grpc

import (
	"context"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

// ManagerServer exposes ShardManagerService, gRPC Health Checking, and Server Reflection.
type ManagerServer struct {
	shardpb.UnimplementedShardManagerServiceServer
	manager    *manager.ShardManager
	cfg        Config
	grpcServer *grpc.Server
	healthSrv  *health.Server
}

// NewManagerServer builds a gRPC server for ShardManager.
func NewManagerServer(mgr *manager.ShardManager, cfg Config) *ManagerServer {
	normalized := cfg.normalized()
	srv := grpc.NewServer(normalized.buildServerOptions()...)
	healthSrv := health.NewServer()
	healthSrv.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)

	ms := &ManagerServer{
		manager:    mgr,
		cfg:        normalized,
		grpcServer: srv,
		healthSrv:  healthSrv,
	}
	shardpb.RegisterShardManagerServiceServer(srv, ms)
	grpc_health_v1.RegisterHealthServer(srv, healthSrv)
	reflection.Register(srv)
	return ms
}

// Serve serves gRPC traffic on lis until stopped.
func (s *ManagerServer) Serve(lis net.Listener) error {
	return s.grpcServer.Serve(lis)
}

// ListenAndServe binds addr and serves ShardManagerService requests.
func (s *ManagerServer) ListenAndServe(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(lis)
}

// GracefulStop marks health NOT_SERVING and drains RPCs up to ShutdownTimeout.
func (s *ManagerServer) GracefulStop(ctx context.Context) {
	s.healthSrv.Shutdown()
	gracefulStopServer(ctx, s.grpcServer, s.cfg.ShutdownTimeout)
}

// GetAssignments implements ShardManagerService.GetAssignments.
func (s *ManagerServer) GetAssignments(_ context.Context, req *shardpb.GetAssignmentsRequest) (*shardpb.GetAssignmentsResponse, error) {
	role := shard.DefaultRole
	if req.GetRole() != nil {
		role = shard.Role(req.GetRole().GetName())
	}
	assignments := s.manager.GetAssignments(role)
	return &shardpb.GetAssignmentsResponse{
		Assignments: toProtoAssignments(assignments),
	}, nil
}

// Register implements ShardManagerService.Register.
func (s *ManagerServer) Register(ctx context.Context, req *shardpb.RegisterRequest) (*shardpb.RegisterResponse, error) {
	if err := s.manager.Register(ctx, fromProtoPod(req.GetPod())); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &shardpb.RegisterResponse{}, nil
}

// Unregister implements ShardManagerService.Unregister.
func (s *ManagerServer) Unregister(ctx context.Context, req *shardpb.UnregisterRequest) (*shardpb.UnregisterResponse, error) {
	if err := s.manager.Unregister(ctx, fromProtoPodAddress(req.GetPodAddress())); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &shardpb.UnregisterResponse{}, nil
}

// NotifyUnhealthyPod implements ShardManagerService.NotifyUnhealthyPod.
func (s *ManagerServer) NotifyUnhealthyPod(ctx context.Context, req *shardpb.NotifyUnhealthyPodRequest) (*shardpb.NotifyUnhealthyPodResponse, error) {
	if err := s.manager.NotifyUnhealthyPod(ctx, fromProtoPodAddress(req.GetPodAddress())); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &shardpb.NotifyUnhealthyPodResponse{}, nil
}

// CheckAllPodsHealth implements ShardManagerService.CheckAllPodsHealth.
func (s *ManagerServer) CheckAllPodsHealth(ctx context.Context, _ *shardpb.CheckAllPodsHealthRequest) (*shardpb.CheckAllPodsHealthResponse, error) {
	if err := s.manager.CheckAllPodsHealth(ctx); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &shardpb.CheckAllPodsHealthResponse{}, nil
}

// GetShardingEvents implements ShardManagerService.GetShardingEvents.
func (s *ManagerServer) GetShardingEvents(_ *shardpb.GetShardingEventsRequest, stream grpc.ServerStreamingServer[shardpb.ShardingEvent]) error {
	ctx := stream.Context()
	ch := s.manager.SubscribeEvents(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(toProtoShardingEvent(ev)); err != nil {
				return err
			}
		}
	}
}
