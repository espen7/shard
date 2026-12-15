package grpc

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	shardpb "github.com/espen7/shard/pkg/grpc/gen"
	"github.com/espen7/shard/pkg/shard"
)

// ManagerClient implements shard.ShardManagerClient over gRPC.
type ManagerClient struct {
	conn          *grpc.ClientConn
	client        shardpb.ShardManagerServiceClient
	serverVersion string
	timeout       time.Duration
}

// NewManagerClient creates a gRPC client connected to target (e.g., "localhost:8080").
func NewManagerClient(target string, serverVersion string, timeout time.Duration, cfg Config) (*ManagerClient, error) {
	conn, err := grpc.NewClient(target, cfg.buildDialOptions()...)
	if err != nil {
		return nil, fmt.Errorf("grpc manager client dial %s: %w", target, err)
	}
	return &ManagerClient{
		conn:          conn,
		client:        shardpb.NewShardManagerServiceClient(conn),
		serverVersion: serverVersion,
		timeout:       timeout,
	}, nil
}

// Close closes the underlying gRPC channel.
func (c *ManagerClient) Close() error {
	return c.conn.Close()
}

func (c *ManagerClient) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if c.timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

// Register announces this pod's address, version, and role to the Shard Manager.
func (c *ManagerClient) Register(ctx context.Context, podAddress shard.PodAddress, role shard.Role) error {
	reqCtx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err := c.client.Register(reqCtx, &shardpb.RegisterRequest{
		Pod: toProtoPod(shard.Pod{
			Address: podAddress,
			Version: c.serverVersion,
			Role:    role,
		}),
	})
	return err
}

// Unregister notifies the Shard Manager that this pod is stopping.
func (c *ManagerClient) Unregister(ctx context.Context, podAddress shard.PodAddress) error {
	reqCtx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err := c.client.Unregister(reqCtx, &shardpb.UnregisterRequest{
		PodAddress: toProtoPodAddress(podAddress),
	})
	return err
}

// NotifyUnhealthyPod alerts the Shard Manager that podAddress failed a transport request.
func (c *ManagerClient) NotifyUnhealthyPod(ctx context.Context, podAddress shard.PodAddress) error {
	reqCtx, cancel := c.withTimeout(ctx)
	defer cancel()
	_, err := c.client.NotifyUnhealthyPod(reqCtx, &shardpb.NotifyUnhealthyPodRequest{
		PodAddress: toProtoPodAddress(podAddress),
	})
	return err
}

// GetAssignments fetches the current shard assignment table for role.
func (c *ManagerClient) GetAssignments(ctx context.Context, role shard.Role) (map[shard.ShardID]*shard.PodAddress, error) {
	reqCtx, cancel := c.withTimeout(ctx)
	defer cancel()
	resp, err := c.client.GetAssignments(reqCtx, &shardpb.GetAssignmentsRequest{
		Role: &shardpb.Role{Name: role.String()},
	})
	if err != nil {
		return nil, err
	}
	return fromProtoAssignments(resp.GetAssignments()), nil
}
