package grpc

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	// DefaultMaxInboundMessageSize is the default maximum gRPC message size (32 MiB)
	// for both client receive and server receive operations.
	DefaultMaxInboundMessageSize = 32 * 1024 * 1024
	// DefaultBatchStreamCount is the default number of persistent SendBatch streams per target pod.
	DefaultBatchStreamCount = 1
	// DefaultBatchMaxSize is the default maximum number of envelopes packed into a single MessageBatch or ReplyBatch.
	DefaultBatchMaxSize = 1024
	// DefaultBatchQueueCapacity is the default outbound queue capacity per SendBatch stream.
	DefaultBatchQueueCapacity = 16384
)

// Config configures the gRPC transport for Pods, ShardingServer, ManagerClient, and ManagerServer.
type Config struct {
	MaxInboundMessageSize    int
	ShutdownTimeout          time.Duration
	DisableBatchStream       bool
	BatchStreamCount         int
	BatchMaxSize             int
	BatchQueueCapacity       int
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
		BatchStreamCount:      DefaultBatchStreamCount,
		BatchMaxSize:          DefaultBatchMaxSize,
		BatchQueueCapacity:    DefaultBatchQueueCapacity,
	}
}

func (c Config) normalized() Config {
	if c.MaxInboundMessageSize <= 0 {
		c.MaxInboundMessageSize = DefaultMaxInboundMessageSize
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 3 * time.Second
	}
	if c.BatchStreamCount <= 0 {
		c.BatchStreamCount = DefaultBatchStreamCount
	}
	if c.BatchMaxSize <= 0 {
		c.BatchMaxSize = DefaultBatchMaxSize
	}
	if c.BatchQueueCapacity <= 0 {
		c.BatchQueueCapacity = DefaultBatchQueueCapacity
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
