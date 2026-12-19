package grpc

import (
	"context"
	"errors"
	"io"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

// ShardingServer exposes the gRPC ShardingService for a pod's Sharding runtime.
type ShardingServer struct {
	shardpb.UnimplementedShardingServiceServer
	sharding   *shard.Sharding
	cfg        Config
	grpcServer *grpc.Server
}

// NewShardingServer builds a gRPC server registered with ShardingService and Server Reflection.
func NewShardingServer(sharding *shard.Sharding, cfg Config) *ShardingServer {
	normalized := cfg.normalized()
	srv := grpc.NewServer(normalized.buildServerOptions()...)
	ss := &ShardingServer{
		sharding:   sharding,
		cfg:        normalized,
		grpcServer: srv,
	}
	shardpb.RegisterShardingServiceServer(srv, ss)
	reflection.Register(srv)
	return ss
}

// Serve serves gRPC traffic on lis until stopped.
func (s *ShardingServer) Serve(lis net.Listener) error {
	return s.grpcServer.Serve(lis)
}

// ListenAndServe binds addr and serves ShardingService requests.
func (s *ShardingServer) ListenAndServe(addr string) error {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(lis)
}

// GracefulStop drains active RPCs up to ShutdownTimeout before forcing Stop.
func (s *ShardingServer) GracefulStop(ctx context.Context) {
	gracefulStopServer(ctx, s.grpcServer, s.cfg.ShutdownTimeout)
}

func (s *ShardingServer) checkRole(role string) error {
	expected := s.sharding.Role().String()
	if role != expected {
		return status.Errorf(codes.FailedPrecondition, "shards of role %s sent to a pod of role %s", role, expected)
	}
	return nil
}

// AssignShards implements ShardingService.AssignShards.
// Requests whose role does not match the pod's configured Role fail with codes.FailedPrecondition.
func (s *ShardingServer) AssignShards(ctx context.Context, req *shardpb.AssignShardsRequest) (*shardpb.AssignShardsResponse, error) {
	if err := s.checkRole(req.GetRole()); err != nil {
		return nil, err
	}
	s.sharding.HandleAssign(ctx, toShardIDs(req.GetShards()))
	return &shardpb.AssignShardsResponse{}, nil
}

// UnassignShards implements ShardingService.UnassignShards.
// Requests whose role does not match the pod's configured Role fail with codes.FailedPrecondition.
func (s *ShardingServer) UnassignShards(ctx context.Context, req *shardpb.UnassignShardsRequest) (*shardpb.UnassignShardsResponse, error) {
	if err := s.checkRole(req.GetRole()); err != nil {
		return nil, err
	}
	s.sharding.HandleUnassign(ctx, toShardIDs(req.GetShards()))
	return &shardpb.UnassignShardsResponse{}, nil
}

// PingShards implements ShardingService.PingShards.
func (s *ShardingServer) PingShards(context.Context, *shardpb.PingShardsRequest) (*shardpb.PingShardsResponse, error) {
	return &shardpb.PingShardsResponse{}, nil
}

// Send implements ShardingService.Send.
func (s *ShardingServer) Send(ctx context.Context, req *shardpb.BinaryMessage) (*shardpb.SendResponse, error) {
	reply, err := s.sharding.HandleSend(ctx, fromProtoBinaryMessage(req))
	if err != nil {
		return nil, mapServerError(err)
	}
	return toProtoSendResponse(reply), nil
}

// SendStream implements ShardingService.SendStream.
func (s *ShardingServer) SendStream(stream grpc.ClientStreamingServer[shardpb.BinaryMessage, shardpb.SendResponse]) error {
	ctx := stream.Context()
	inStream, inWriter := shard.NewStream[shard.BinaryMessage](16)

	recvDone := make(chan struct{})
	go func() {
		defer close(recvDone)
		for {
			msg, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				inWriter.CloseWithError(nil)
				return
			}
			if err != nil {
				inWriter.CloseWithError(err)
				return
			}
			if sendErr := inWriter.Send(ctx, fromProtoBinaryMessage(msg)); sendErr != nil {
				inWriter.CloseWithError(sendErr)
				return
			}
		}
	}()

	reply, err := s.sharding.HandleSendStream(ctx, inStream)
	_ = inStream.Close()
	<-recvDone
	if err != nil {
		return mapServerError(err)
	}
	return stream.SendAndClose(toProtoSendResponse(reply))
}

// SendStreamAndReceiveStream implements ShardingService.SendStreamAndReceiveStream.
func (s *ShardingServer) SendStreamAndReceiveStream(stream grpc.BidiStreamingServer[shardpb.BinaryMessage, shardpb.SendResponse]) error {
	ctx := stream.Context()
	inStream, inWriter := shard.NewStream[shard.BinaryMessage](16)

	go func() {
		for {
			msg, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				inWriter.CloseWithError(nil)
				return
			}
			if err != nil {
				inWriter.CloseWithError(err)
				return
			}
			if sendErr := inWriter.Send(ctx, fromProtoBinaryMessage(msg)); sendErr != nil {
				inWriter.CloseWithError(sendErr)
				return
			}
		}
	}()

	replies, err := s.sharding.HandleSendStreamAndReceiveStream(ctx, inStream)
	if err != nil {
		_ = inStream.Close()
		return mapServerError(err)
	}
	defer func() {
		_ = replies.Close()
		_ = inStream.Close()
	}()

	for {
		reply, nextErr := replies.Next(ctx)
		if errors.Is(nextErr, io.EOF) {
			return nil
		}
		if nextErr != nil {
			return mapServerError(nextErr)
		}
		if sendErr := stream.Send(toProtoSendResponse(reply)); sendErr != nil {
			return sendErr
		}
	}
}

func mapServerError(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}

func gracefulStopServer(ctx context.Context, srv *grpc.Server, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.GracefulStop()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		srv.Stop()
		<-done
	case <-ctx.Done():
		srv.Stop()
		<-done
	}
}
