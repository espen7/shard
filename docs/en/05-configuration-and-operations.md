# 05. Configuration and Operations

English | [简体中文](../zh-CN/05-configuration-and-operations.md)

[← Topics, Singletons, and Interceptors](04-topics-singletons-interceptors.md) · [Documentation Index](../README.md) · [Next: Rebalancing and Troubleshooting →](06-rebalancing-and-troubleshooting.md)

This chapter documents every configuration surface, pluggable backend, CLI flag, and operational best practice for running `shard` in production.

## Pod Configuration (`shard.Config`)

Create defaults with `shard.DefaultConfig()`:

| Field | Default | Description |
|---|---|---|
| `Role` | `shard.DefaultRole` (`"default"`) | Logical pod group and isolation key. |
| `NumberOfShards` | `300` | Total shards per role (`1..NumberOfShards`). Keep identical across all pods in a role. |
| `SelfHost` | `"localhost"` | Advertised hostname or pod IP used by peers to reach this pod. |
| `ShardingPort` | `54321` | gRPC port served by `ShardingServer`. |
| `ShardManagerHost` | `"localhost"` | Hostname of the Shard Manager. |
| `ShardManagerPort` | `8080` | gRPC port of the Shard Manager. |
| `ServerVersion` | `"1.0.0"` | Version string used for version-aware placement during rolling upgrades. |
| `EntityMaxIdleTime` | `1m` | Idle duration before an inactive entity is stopped and reaped. |
| `EntityTerminationTimeout` | `3s` | Grace period for draining and cleaning up entities on stop. |
| `SendTimeout` | `10s` | Default deadline for `Send` / `SendDiscard` (`shard.NoSendTimeout` disables). |
| `UnregisterRetryInterval` | `3s` | Delay between graceful unregister retries on shutdown. |
| `UnregisterRetryCount` | `5` | Maximum number of graceful unregister attempts. |
| `GlobalInterceptor` | zero value | Optional pod-wide `EntityInterceptor[any]`. |
| `Metrics` | `NoopShardingMetrics` | Optional `ShardingMetrics` implementation. |
| `Logger` | `slog.Default()` | Structured logger. |

## Manager Configuration (`manager.Config`)

Create defaults with `manager.DefaultConfig()`:

| Field | Default | Description |
|---|---|---|
| `APIPort` | `8080` | gRPC port for `ShardManagerService`. |
| `NumberOfShards` | `300` per `Role` | Function `func(shard.Role) int` returning shard count for each role. |
| `RebalanceInterval` | `20s` | Background interval for periodic rebalancing. |
| `RebalanceRetryInterval` | `10s` | Retry delay after a rebalance error. |
| `RebalanceRate` | `0.02` | Maximum fraction of shards moved during a regular rebalance cycle. |
| `PingTimeout` | `3s` | Timeout when pinging pods before assigning shards. |
| `PodHealthCheckInterval` | `1m` | Periodic sweep interval for checking dead pods. |
| `PersistRetryCount` | `100` | Maximum retries when persisting state to `Storage`. |
| `PersistRetryInterval` | `3s` | Delay between persistence retries. |
| `ShutdownPersistTimeout` | `10s` | Timeout for flushing final state during shutdown. |
| `Metrics` | `NoopManagerMetrics` | Optional `ManagerMetrics` implementation. |
| `Logger` | `slog.Default()` | Structured logger. |

## Transport and Backend Defaults

### gRPC (`pkg/grpc.DefaultConfig()`)

- `MaxInboundMessageSize`: `32 MiB` (`DefaultMaxInboundMessageSize`)
- `ShutdownTimeout`: `3s`
- Supports custom `DialOptions`, `ServerOptions`, and unary/stream client & server interceptors (e.g., TLS/mTLS, OpenTelemetry, auth).

### Redis Storage (`pkg/storage/redis.DefaultConfig()`)

- `AssignmentsKey`: `shard_assignments:<role>` (Redis Hash storing shard -> pod address)
- `PodsKey`: `pods` (Redis Hash storing registered pods; updated atomically via Lua script)
- Uses Redis Pub/Sub to push assignment changes to watching pods via `WatchAssignments`.

### Kubernetes Pod Health (`pkg/health/k8s.DefaultConfig()`)

- `CacheSize`: `500`
- `CacheDuration`: `3s`
- Uses `singleflight` to deduplicate concurrent checks for the same pod.
- **Conservative fail-open**: on transient Kubernetes API errors, pods are treated as alive so temporary control-plane glitches never trigger mass evictions.

## Standalone `cmd/shard-manager` Binary

The repository provides a ready-to-run Shard Manager binary:

| Flag | Environment Variable | Default | Description |
|---|---|---|---|
| `-port` | `SHARD_MANAGER_PORT` | `8080` | gRPC API listening port |
| `-shards` | `SHARD_NUM_SHARDS` | `300` | Number of shards per role |
| `-storage` | `SHARD_STORAGE` | `memory` | Storage backend (`memory` or `redis`) |
| `-redis-addr` | `SHARD_REDIS_ADDR` | `localhost:6379` | Redis address when `-storage=redis` |
| `-health` | `SHARD_HEALTH` | `local` | Health checker (`local`, `noop`, or `k8s`) |
| `-kubeconfig` | `KUBECONFIG` | `""` | Optional kubeconfig path when `-health=k8s` (empty uses in-cluster config) |

Example production launch on Kubernetes with Redis:

```sh
shard-manager \
  -port 8080 \
  -shards 300 \
  -storage redis \
  -redis-addr redis.default.svc.cluster.local:6379 \
  -health k8s
```

`ManagerServer` registers both **gRPC Server Reflection** and standard **gRPC Health Checking** (`grpc.health.v1.Health`), so Kubernetes gRPC readiness/liveness probes work out of the box.

## Observability and Metrics

Implement `shard.ShardingMetrics` on pods and `shard.ManagerMetrics` on the manager to export gauges and counters (for example, to Prometheus or OpenTelemetry):

- **Pod gauges**: `SetShards`, `AddShards`, `AddEntities`, `AddSingletons`
- **Manager gauges & counters**: `SetPods`, `SetAssignedShards`, `SetUnassignedShards`, `IncRebalances`, `IncPodHealthChecked`

## Graceful Shutdown Checklist

On `SIGINT` / `SIGTERM`:

1. Call `sharding.Close(shutdownCtx)` — stops singletons, drains active entities (running each `cleanup` hook), unregisters from the manager, and closes the assignment watch.
2. Call `shardingServer.GracefulStop(shutdownCtx)` — drains in-flight gRPC calls up to `ShutdownTimeout`.
3. For the manager: call `managerServer.GracefulStop(shutdownCtx)` (marks health `NOT_SERVING` first) and then stop the `ShardManager` (persists final state within `ShutdownPersistTimeout`).

## Building and Testing

```sh
make fmt               # gofmt -s -w .
make vet               # go vet ./...
make test              # go test -race -count=1 ./...
REDIS_ADDR=localhost:6379 make test-integration
make bench             # benchmarks in pkg/shard and pkg/grpc
make build             # go build ./...
```
