package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	mgrCfg := manager.DefaultConfig()
	mgrCfg.Logger = logger

	grpcCfg := shardgrpc.DefaultConfig()
	pods := shardgrpc.NewPods(grpcCfg)
	defer func() { _ = pods.Close() }()

	storage := shard.NewMemoryStorage()
	defer storage.Close()

	mgr, err := manager.Start(ctx, mgrCfg, storage, pods, shard.PingPodsHealth{Pods: pods})
	if err != nil {
		logger.Error("failed to start manager", "err", err)
		os.Exit(1)
	}

	srv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	go func() {
		addr := fmt.Sprintf(":%d", mgrCfg.APIPort)
		logger.Info("simple ShardManager listening", "addr", addr)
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
