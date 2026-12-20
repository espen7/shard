package grpc

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// DefaultMaxInboundMessageSize is the default maximum gRPC message size (32 MiB)
// for both client receive and server receive operations.
const DefaultMaxInboundMessageSize = 32 * 1024 * 1024

// Config configures the gRPC transport for Pods, ShardingServer, ManagerClient, and ManagerServer.
type Config struct {
	MaxInboundMessageSize    int
	ShutdownTimeout          time.Duration
	DialOptions              []grpc.DialOption
	ServerOptions            []grpc.ServerOption
	UnaryClientInterceptors  []grpc.UnaryClientInterceptor
	StreamClientInterceptors []grpc.StreamClientInterceptor
	UnaryServerInterceptors  []grpc.UnaryServerInterceptor
	StreamServerInterceptors []grpc.StreamServerInterceptor
}

// DefaultConfig returns a Config matching the reference GrpcConfig defaults.
func DefaultConfig() Config {
	return Config{
		MaxInboundMessageSize: DefaultMaxInboundMessageSize,
		ShutdownTimeout:       3 * time.Second,
	}
}

func (c Config) normalized() Config {
	if c.MaxInboundMessageSize <= 0 {
		c.MaxInboundMessageSize = DefaultMaxInboundMessageSize
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 3 * time.Second
	}
	return c
}

func (c Config) buildDialOptions() []grpc.DialOption {
	cfg := c.normalized()
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(cfg.MaxInboundMessageSize)),
	}
	if len(cfg.UnaryClientInterceptors) > 0 {
		opts = append(opts, grpc.WithChainUnaryInterceptor(cfg.UnaryClientInterceptors...))
	}
	if len(cfg.StreamClientInterceptors) > 0 {
		opts = append(opts, grpc.WithChainStreamInterceptor(cfg.StreamClientInterceptors...))
	}
	opts = append(opts, cfg.DialOptions...)
	return opts
}

func (c Config) buildServerOptions() []grpc.ServerOption {
	cfg := c.normalized()
	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(cfg.MaxInboundMessageSize),
	}
	if len(cfg.UnaryServerInterceptors) > 0 {
		opts = append(opts, grpc.ChainUnaryInterceptor(cfg.UnaryServerInterceptors...))
	}
	if len(cfg.StreamServerInterceptors) > 0 {
		opts = append(opts, grpc.ChainStreamInterceptor(cfg.StreamServerInterceptors...))
	}
	opts = append(opts, cfg.ServerOptions...)
	return opts
}
