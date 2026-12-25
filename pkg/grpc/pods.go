package grpc

import (
	"context"
	"errors"
	"io"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

// GrpcPods implements shard.Pods using pooled gRPC client connections per PodAddress.
type GrpcPods struct {
	cfg      Config
	dialOpts []grpc.DialOption

	mu        sync.RWMutex
	conns     map[shard.PodAddress]*grpc.ClientConn
	endpoints map[shard.PodAddress]*podEndpoint
	closed    bool
}

// NewPods creates a GrpcPods transport pool. Call Close on shutdown to close all open channels.
func NewPods(cfg Config) *GrpcPods {
	normalized := cfg.normalized()
	return &GrpcPods{
		cfg:       normalized,
		dialOpts:  normalized.buildDialOptions(),
		conns:     make(map[shard.PodAddress]*grpc.ClientConn),
		endpoints: make(map[shard.PodAddress]*podEndpoint),
	}
}

// Close closes all cached batch streams and pod gRPC connections.
func (p *GrpcPods) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	endpoints := make([]*podEndpoint, 0, len(p.endpoints))
	for addr, ep := range p.endpoints {
		endpoints = append(endpoints, ep)
		delete(p.endpoints, addr)
	}
	conns := make([]*grpc.ClientConn, 0, len(p.conns))
	for addr, conn := range p.conns {
		conns = append(conns, conn)
		delete(p.conns, addr)
	}
	p.mu.Unlock()

	// Stop batch streams before closing underlying gRPC channels.
	for _, ep := range endpoints {
		ep.close()
	}

	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (p *GrpcPods) client(pod shard.PodAddress) (shardpb.ShardingServiceClient, error) {
	p.mu.RLock()
	closed := p.closed
	conn, ok := p.conns[pod]
	p.mu.RUnlock()
	if closed {
		return nil, &shard.PodUnavailableError{Pod: pod}
	}
	if ok {
		return shardpb.NewShardingServiceClient(conn), nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, &shard.PodUnavailableError{Pod: pod}
	}
	if existing, exists := p.conns[pod]; exists {
		return shardpb.NewShardingServiceClient(existing), nil
	}
	// grpc.NewClient initializes channel state without blocking on network dial I/O.
	created, err := grpc.NewClient(pod.String(), p.dialOpts...)
	if err != nil {
		return nil, &shard.PodUnavailableError{Pod: pod, Err: err}
	}
	p.conns[pod] = created
	return shardpb.NewShardingServiceClient(created), nil
}

func mapClientError(pod shard.PodAddress, streamedReplies bool, err error) error {
	if err == nil {
		return nil
	}
	switch status.Code(err) {
	case codes.Canceled:
		if streamedReplies {
			return shard.ErrStreamCancelled
		}
		return &shard.PodUnavailableError{Pod: pod, Err: err}
	case codes.Unavailable:
		return &shard.PodUnavailableError{Pod: pod, Err: err}
	default:
		return err
	}
}

// AssignShards instructs pod to start hosting the given shards for role.
func (p *GrpcPods) AssignShards(ctx context.Context, pod shard.PodAddress, role shard.Role, shards []shard.ShardID) error {
	c, err := p.client(pod)
	if err != nil {
		return err
	}
	_, err = c.AssignShards(ctx, &shardpb.AssignShardsRequest{
		Shards: toInt32Shards(shards),
		Role:   role.String(),
	})
	return mapClientError(pod, false, err)
}

// UnassignShards instructs pod to drain and stop hosting the given shards for role.
func (p *GrpcPods) UnassignShards(ctx context.Context, pod shard.PodAddress, role shard.Role, shards []shard.ShardID) error {
	c, err := p.client(pod)
	if err != nil {
		return err
	}
	_, err = c.UnassignShards(ctx, &shardpb.UnassignShardsRequest{
		Shards: toInt32Shards(shards),
		Role:   role.String(),
	})
	return mapClientError(pod, false, err)
}

// Ping verifies pod responsiveness.
func (p *GrpcPods) Ping(ctx context.Context, pod shard.PodAddress) error {
	c, err := p.client(pod)
	if err != nil {
		return err
	}
	_, err = c.PingShards(ctx, &shardpb.PingShardsRequest{})
	return mapClientError(pod, false, err)
}

func (p *GrpcPods) endpoint(pod shard.PodAddress) (*podEndpoint, error) {
	p.mu.RLock()
	closed := p.closed
	ep, ok := p.endpoints[pod]
	p.mu.RUnlock()
	if closed {
		return nil, &shard.PodUnavailableError{Pod: pod}
	}
	if ok {
		return ep, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, &shard.PodUnavailableError{Pod: pod}
	}
	if existing, exists := p.endpoints[pod]; exists {
		return existing, nil
	}
	conn, exists := p.conns[pod]
	if !exists {
		created, err := grpc.NewClient(pod.String(), p.dialOpts...)
		if err != nil {
			return nil, &shard.PodUnavailableError{Pod: pod, Err: err}
		}
		p.conns[pod] = created
		conn = created
	}
	ep = newPodEndpoint(pod, conn, p.cfg)
	p.endpoints[pod] = ep
	return ep, nil
}

// SendMessage sends a unary or fire-and-forget BinaryMessage to pod.
// When batch streaming is enabled (default), it routes through the persistent SendBatch stream
// and automatically falls back to unary Send if the peer returns codes.Unimplemented.
func (p *GrpcPods) SendMessage(ctx context.Context, pod shard.PodAddress, msg shard.BinaryMessage) (shard.BinaryReply, error) {
	if !p.cfg.DisableBatchStream {
		ep, err := p.endpoint(pod)
		if err != nil {
			return shard.BinaryReply{}, err
		}
		if !ep.unsupported.Load() {
			reply, sendErr := ep.send(ctx, msg)
			if !errors.Is(sendErr, errBatchUnsupported) {
				return reply, sendErr
			}
		}
	}
	c, err := p.client(pod)
	if err != nil {
		return shard.BinaryReply{}, err
	}
	resp, err := c.Send(ctx, toProtoBinaryMessage(msg))
	if err != nil {
		return shard.BinaryReply{}, mapClientError(pod, false, err)
	}
	return fromProtoSendResponse(resp), nil
}

// SendFireAndForget implements shard.FireAndForgetPods using the persistent SendBatch stream.
// When batch streaming is disabled or unsupported by the peer, it falls back to unary Send.
func (p *GrpcPods) SendFireAndForget(ctx context.Context, pod shard.PodAddress, msg shard.BinaryMessage) error {
	msg.ExpectsReply = false
	if !p.cfg.DisableBatchStream {
		ep, err := p.endpoint(pod)
		if err != nil {
			return err
		}
		if !ep.unsupported.Load() {
			tellErr := ep.tell(ctx, msg)
			if !errors.Is(tellErr, errBatchUnsupported) {
				return tellErr
			}
		}
	}
	_, err := p.SendMessage(ctx, pod, msg)
	return err
}

// SendStream streams ordered fire-and-forget messages to pod.
func (p *GrpcPods) SendStream(ctx context.Context, pod shard.PodAddress, msgs *shard.Stream[shard.BinaryMessage]) (shard.BinaryReply, error) {
	if msgs != nil {
		defer func() {
			_ = msgs.Close()
		}()
	}
	c, err := p.client(pod)
	if err != nil {
		return shard.BinaryReply{}, err
	}
	stream, err := c.SendStream(ctx)
	if err != nil {
		return shard.BinaryReply{}, mapClientError(pod, false, err)
	}

	if msgs != nil {
		for {
			msg, nextErr := msgs.Next(ctx)
			if errors.Is(nextErr, io.EOF) {
				break
			}
			if nextErr != nil {
				_ = stream.CloseSend()
				return shard.BinaryReply{}, nextErr
			}
			if sendErr := stream.Send(toProtoBinaryMessage(msg)); sendErr != nil {
				if errors.Is(sendErr, io.EOF) {
					break
				}
				return shard.BinaryReply{}, mapClientError(pod, false, sendErr)
			}
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return shard.BinaryReply{}, mapClientError(pod, false, err)
	}
	return fromProtoSendResponse(resp), nil
}

// SendStreamAndReceiveStream opens a bidirectional streaming RPC to pod.
func (p *GrpcPods) SendStreamAndReceiveStream(
	ctx context.Context,
	pod shard.PodAddress,
	msgs *shard.Stream[shard.BinaryMessage],
) (*shard.Stream[shard.BinaryReply], error) {
	c, err := p.client(pod)
	if err != nil {
		if msgs != nil {
			_ = msgs.Close()
		}
		return nil, err
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	stream, err := c.SendStreamAndReceiveStream(streamCtx)
	if err != nil {
		cancelStream()
		if msgs != nil {
			_ = msgs.Close()
		}
		return nil, mapClientError(pod, true, err)
	}

	outStream, outWriter := shard.NewStream[shard.BinaryReply](16)

	sendDone := make(chan struct{})
	go func() {
		defer close(sendDone)
		defer func() {
			_ = stream.CloseSend()
			if msgs != nil {
				_ = msgs.Close()
			}
		}()
		if msgs == nil {
			return
		}
		for {
			msg, nextErr := msgs.Next(streamCtx)
			if nextErr != nil {
				return
			}
			if sendErr := stream.Send(toProtoBinaryMessage(msg)); sendErr != nil {
				return
			}
		}
	}()

	go func() {
		defer func() {
			cancelStream()
			<-sendDone
		}()
		for {
			resp, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				outWriter.CloseWithError(nil)
				return
			}
			if recvErr != nil {
				outWriter.CloseWithError(mapClientError(pod, true, recvErr))
				return
			}
			if sendErr := outWriter.Send(streamCtx, fromProtoSendResponse(resp)); sendErr != nil {
				outWriter.CloseWithError(sendErr)
				return
			}
		}
	}()

	return outStream, nil
}
