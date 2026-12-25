package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/espen7/shard/examples/simple/guild"
	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/shard"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := shard.DefaultConfig()
	cfg.Logger = logger

	grpcCfg := shardgrpc.DefaultConfig()
	pods := shardgrpc.NewPods(grpcCfg)
	defer func() { _ = pods.Close() }()

	mgrClient, err := shardgrpc.NewManagerClient(
		fmt.Sprintf("%s:%d", cfg.ShardManagerHost, cfg.ShardManagerPort),
		cfg.ServerVersion,
		cfg.ShardManagerTimeout,
		grpcCfg,
	)
	if err != nil {
		logger.Error("failed to create manager client", "err", err)
		os.Exit(1)
	}
	defer func() { _ = mgrClient.Close() }()

	storage := shard.NewMemoryStorage()
	defer storage.Close()

	sharding, err := shard.New(ctx, cfg, storage, pods, mgrClient)
	if err != nil {
		logger.Error("failed to start sharding", "err", err)
		os.Exit(1)
	}
	defer func() { _ = sharding.Close(context.Background()) }()

	unregEntity, err := shard.RegisterEntity(sharding, guild.TypeKey, guild.Behavior)
	if err != nil {
		logger.Error("failed to register entity", "err", err)
		os.Exit(1)
	}
	defer unregEntity()

	podSrv := shardgrpc.NewShardingServer(sharding, grpcCfg)
	go func() {
		addr := fmt.Sprintf(":%d", cfg.ShardingPort)
		logger.Info("simple Guild pod listening", "addr", addr)
		if err := podSrv.ListenAndServe(addr); err != nil {
			logger.Error("pod server stopped", "err", err)
		}
	}()
	defer podSrv.GracefulStop(context.Background())

	if err := sharding.Register(ctx); err != nil {
		logger.Error("failed to register pod", "err", err)
		os.Exit(1)
	}
	defer func() { _ = sharding.Unregister(context.Background()) }()

	guildRef := shard.EntityRefFor(sharding, guild.TypeKey, "guild1")
	for i := 1; i <= 6; i++ {
		members, joinErr := shard.Ask[guild.Msg, []string](ctx, guildRef, guild.Join{UserID: fmt.Sprintf("user%d", i)})
		if joinErr != nil {
			var fullErr *guild.GuildFullError
			if errors.As(joinErr, &fullErr) {
				logger.Info("guild full as expected", "max", fullErr.MaxMembers)
			} else {
				logger.Error("join failed", "err", joinErr)
			}
			continue
		}
		logger.Info("joined guild1", "members", members)
	}
}
