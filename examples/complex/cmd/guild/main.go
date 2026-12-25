package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	goredis "github.com/redis/go-redis/v9"

	"github.com/espen7/shard/examples/simple/guild"
	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/shard"
	redisstorage "github.com/espen7/shard/pkg/storage/redis"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	redisAddr := envOrDefault("REDIS_ADDR", "localhost:6379")
	rc := goredis.NewClient(&goredis.Options{Addr: redisAddr})
	defer func() { _ = rc.Close() }()

	storage, err := redisstorage.NewStorage(rc, redisstorage.DefaultConfig())
	if err != nil {
		logger.Error("failed to initialize redis storage", "err", err)
		os.Exit(1)
	}

	cfg := shard.DefaultConfig()
	cfg.ShardingPort = envIntOrDefault("PORT", cfg.ShardingPort)
	cfg.ShardManagerHost = envOrDefault("MANAGER_HOST", cfg.ShardManagerHost)
	cfg.ShardManagerPort = envIntOrDefault("MANAGER_PORT", cfg.ShardManagerPort)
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

	sharding, err := shard.New(ctx, cfg, storage, pods, mgrClient)
	if err != nil {
		logger.Error("failed to start sharding", "err", err)
		os.Exit(1)
	}
	defer func() { _ = sharding.Close(context.Background()) }()

	unreg, err := shard.RegisterEntity(sharding, guild.TypeKey, guild.Behavior)
	if err != nil {
		logger.Error("failed to register entity", "err", err)
		os.Exit(1)
	}
	defer unreg()

	podSrv := shardgrpc.NewShardingServer(sharding, grpcCfg)
	go func() {
		addr := fmt.Sprintf(":%d", cfg.ShardingPort)
		logger.Info("complex Guild pod listening", "addr", addr, "redis", redisAddr)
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
	members, err := shard.Ask[guild.Msg, []string](ctx, guildRef, guild.Join{UserID: fmt.Sprintf("pod-%d-user", cfg.ShardingPort)})
	if err != nil {
		logger.Error("join failed", "err", err)
	} else {
		logger.Info("guild1 state", "members", members)
	}

	<-ctx.Done()
	logger.Info("shutting down complex Guild pod")
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
