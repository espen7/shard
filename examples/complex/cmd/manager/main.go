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

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/manager"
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

	mgrCfg := manager.DefaultConfig()
	mgrCfg.APIPort = envIntOrDefault("MANAGER_PORT", mgrCfg.APIPort)
	mgrCfg.Logger = logger

	grpcCfg := shardgrpc.DefaultConfig()
	pods := shardgrpc.NewPods(grpcCfg)
	defer func() { _ = pods.Close() }()

	mgr, err := manager.Start(ctx, mgrCfg, storage, pods, shard.PingPodsHealth{Pods: pods})
	if err != nil {
		logger.Error("failed to start manager", "err", err)
		os.Exit(1)
	}

	srv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	go func() {
		addr := fmt.Sprintf(":%d", mgrCfg.APIPort)
		logger.Info("complex ShardManager listening", "addr", addr, "redis", redisAddr)
		if err := srv.ListenAndServe(addr); err != nil {
			logger.Error("manager server stopped", "err", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), mgrCfg.ShutdownPersistTimeout)
	defer cancel()
	srv.GracefulStop(shutdownCtx)
	if err := mgr.Close(shutdownCtx); err != nil {
		logger.Warn("manager close failed", "err", err)
	}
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
