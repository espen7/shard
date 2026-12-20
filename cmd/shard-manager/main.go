// Command shard-manager runs the standalone Shard Manager gRPC control-plane server.
//
// It supports memory or Redis storage and local, noop, or Kubernetes pod health
// checks, configured via flags or environment variables (SHARD_MANAGER_PORT,
// SHARD_NUM_SHARDS, SHARD_STORAGE, SHARD_REDIS_ADDR, SHARD_HEALTH, KUBECONFIG).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"

	goredis "github.com/redis/go-redis/v9"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	shardgrpc "github.com/espen7/shard/pkg/grpc"
	k8shealth "github.com/espen7/shard/pkg/health/k8s"
	"github.com/espen7/shard/pkg/manager"
	"github.com/espen7/shard/pkg/shard"
	redisstorage "github.com/espen7/shard/pkg/storage/redis"
)

func main() {
	cfg := manager.DefaultConfig()
	numShards := 300
	storageKind := envOrDefault("SHARD_STORAGE", "memory")
	redisAddr := envOrDefault("SHARD_REDIS_ADDR", "localhost:6379")
	healthKind := envOrDefault("SHARD_HEALTH", "local")
	kubeconfig := envOrDefault("KUBECONFIG", "")

	flag.IntVar(&cfg.APIPort, "port", envIntOrDefault("SHARD_MANAGER_PORT", cfg.APIPort), "gRPC API port")
	flag.IntVar(&numShards, "shards", envIntOrDefault("SHARD_NUM_SHARDS", numShards), "number of shards per role")
	flag.StringVar(&storageKind, "storage", storageKind, "storage backend (memory|redis)")
	flag.StringVar(&redisAddr, "redis-addr", redisAddr, "Redis server address when storage=redis")
	flag.StringVar(&healthKind, "health", healthKind, "health backend (local|noop|k8s)")
	flag.StringVar(&kubeconfig, "kubeconfig", kubeconfig, "optional kubeconfig path when health=k8s")
	flag.Parse()

	cfg.NumberOfShards = func(shard.Role) int { return numShards }
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg.Logger = logger

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	grpcCfg := shardgrpc.DefaultConfig()
	pods := shardgrpc.NewPods(grpcCfg)
	defer func() {
		if err := pods.Close(); err != nil {
			logger.Warn("failed to close gRPC pod connections", "err", err)
		}
	}()

	var storage shard.Storage
	switch storageKind {
	case "memory":
		mem := shard.NewMemoryStorage()
		defer mem.Close()
		storage = mem
	case "redis":
		rc := goredis.NewClient(&goredis.Options{Addr: redisAddr})
		defer func() {
			if err := rc.Close(); err != nil {
				logger.Warn("failed to close Redis client", "err", err)
			}
		}()
		rs, err := redisstorage.NewStorage(rc, redisstorage.DefaultConfig())
		if err != nil {
			logger.Error("failed to initialize Redis storage", "err", err)
			os.Exit(1)
		}
		storage = rs
	default:
		logger.Error("unsupported storage backend", "storage", storageKind)
		os.Exit(1)
	}

	var health shard.PodsHealth
	switch healthKind {
	case "local":
		health = shard.PingPodsHealth{Pods: pods}
	case "noop":
		health = shard.NoopPodsHealth{}
	case "k8s":
		k8sCfg, err := loadKubeConfig(kubeconfig)
		if err != nil {
			logger.Error("failed to load Kubernetes config", "err", err)
			os.Exit(1)
		}
		clientset, err := kubernetes.NewForConfig(k8sCfg)
		if err != nil {
			logger.Error("failed to create Kubernetes client", "err", err)
			os.Exit(1)
		}
		kh, err := k8shealth.NewPodsHealth(clientset, k8shealth.DefaultConfig())
		if err != nil {
			logger.Error("failed to create Kubernetes health checker", "err", err)
			os.Exit(1)
		}
		health = kh
	default:
		logger.Error("unsupported health backend", "health", healthKind)
		os.Exit(1)
	}

	mgr, err := manager.Start(ctx, cfg, storage, pods, health)
	if err != nil {
		logger.Error("failed to start Shard Manager", "err", err)
		os.Exit(1)
	}

	srv := shardgrpc.NewManagerServer(mgr, grpcCfg)
	serveErr := make(chan error, 1)
	go func() {
		addr := fmt.Sprintf(":%d", cfg.APIPort)
		logger.Info("Shard Manager server listening", "addr", addr)
		serveErr <- srv.ListenAndServe(addr)
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down Shard Manager")
	case err := <-serveErr:
		if err != nil {
			logger.Error("gRPC server exited with error", "err", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownPersistTimeout)
	defer cancel()
	srv.GracefulStop(shutdownCtx)
	if err := mgr.Close(shutdownCtx); err != nil {
		logger.Warn("failed to close Shard Manager cleanly", "err", err)
	}
}

func loadKubeConfig(path string) (*rest.Config, error) {
	if path != "" {
		return clientcmd.BuildConfigFromFlags("", path)
	}
	return rest.InClusterConfig()
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOrDefault(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil {
			return parsed
		}
	}
	return fallback
}
