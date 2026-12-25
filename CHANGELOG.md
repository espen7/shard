# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-25

### Added

- Proto.Actor-style persistent bidirectional `ShardingService.SendBatch` stream with adaptive batching, per-batch `entity_types`/`entity_ids` string interning, multi-stream sharding (`BatchStreamCount`, `BatchMaxSize`, `BatchQueueCapacity`), automatic reconnect, and transparent fallback to unary `Send` on `codes.Unimplemented` peers.
- Optional `shard.FireAndForgetPods` transport extension and non-blocking `EntityRef.Tell` delivery (no remote enqueue ACK wait; falls back to `TellAck` when unsupported).
- Runnable Go doc examples in `pkg/shard/example_test.go` (`Example`, `ExampleAsk`, `ExampleAskStream`, `ExampleAskDuplex`, `ExampleEntityRef_TellStream`, `ExampleNewBroadcaster`).
- `golangci-lint` v2 configuration (`.golangci.yml`), multi-module `Makefile` targets (`lint`, `vet`, `test`, `build`, `tidy`), updated CI/release workflows, and `scripts/tag-release.sh` for coordinated multi-module tagging.

### Changed

- **Breaking (API naming aligned with Akka Cluster Sharding)**:
  - `EntityType[Msg]` / `NewEntityType` → `EntityTypeKey[Msg]` / `NewEntityTypeKey`
  - `TopicType[Msg]` / `NewTopicType` → `TopicTypeKey[Msg]` / `NewTopicTypeKey`
  - `Messenger[Msg]` / `NewMessenger` → value-type `EntityRef[Msg]` / `EntityRefFor` (zero heap allocation)
  - `Send` / `SendRaw` / `SendDiscard` / `SendStream` → `Ask` / `AskRaw` / `TellAck` / `TellStream`
  - `OpenStream` / `OpenDuplex` / `StreamAutoRestart` / `DuplexAutoRestart` → `AskStream` / `AskDuplex` / `AskStreamAutoRestart` / `AskDuplexAutoRestart`
  - `Config.EntityMaxIdleTime` / `EntityOptions.MaxIdleTime` / `Sharding.TerminateLocalEntity` → `Config.PassivateIdleEntityAfter` / `EntityOptions.PassivateIdleAfter` / `Sharding.PassivateLocalEntity`
  - `Config.SendTimeout` / `NoSendTimeout` / `ErrSendTimeout` / `SendTimeoutError` → `Config.AskTimeout` / `NoAskTimeout` / `ErrAskTimeout` / `AskTimeoutError`
  - `Broadcaster.BroadcastDiscard` → `Broadcaster.BroadcastTellAck`
- **Breaking (Multi-module layout)**: Split optional backends and binaries (`pkg/storage/redis`, `pkg/health/k8s`, `cmd/shard-manager`, `examples`) into independent Go submodules wired via `go.work`, reducing root `go.mod` direct dependencies to `google.golang.org/grpc` and `google.golang.org/protobuf`.

### Fixed

- Snapshot initial rebalance inputs before spawning goroutines in `ShardManager`.
- Fixed guide examples referencing `RegisterEntity`, `LoadEntity`, `UnboundedMailbox`, and `Config.EntityInterceptor`.

## [0.1.0] - 2026-12-19

### Added

- Core distributed entity sharding runtime in `pkg/shard` (Go 1.26+): `Sharding`, `EntityType[Msg]`, bounded/unbounded mailboxes, idle reaping, `ConcurrentMessage` / `UninterruptibleMessage` traits, and `EntityInterceptor` hooks.
- Location-transparent messaging (`Send`, `SendDiscard`) with typed business error preservation (`errors.As`) and cluster error classification (`IsClusterError`).
- Bidirectional streaming (`OpenStream`, `SendStream`, `OpenDuplex`) built on `Stream[T]` / `iter.Seq2`, plus auto-restarting helpers (`StreamAutoRestart`, `DuplexAutoRestart`).
- Cluster singletons (`RegisterSingleton`), distributed topics and broadcasts (`TopicType[Msg]`, `Broadcast`, `BroadcastDiscard`), and per-`Role` isolation.
- Pluggable codecs (`JSONCodec`, `ProtoCodec`, `UniformCodec`), metrics interfaces (`ShardingMetrics`, `ManagerMetrics`), and in-process test helpers (`NewLocalSharding`, `LocalPods`, `MemoryStorage`).
- Control-plane `ShardManager` in `pkg/manager` with startup recovery, `PodsHealth` sweeps, self-healing, and version-aware rolling-upgrade rebalancing.
- gRPC transport and control-plane bindings in `pkg/grpc` (with server reflection and `grpc.health.v1.Health`) and Protobuf definitions under `api/proto/shard/v1`.
- Redis-backed `Storage` (`pkg/storage/redis`) using hashes, Lua atomic pod replacement, and Pub/Sub assignment watches.
- Kubernetes pod liveness checker (`pkg/health/k8s`) with TTL caching, `singleflight`, and conservative fail-open behavior.
- Standalone `cmd/shard-manager` server binary supporting `memory`/`redis` storage and `local`/`noop`/`k8s` health backends.
- Runnable `simple` and `complex` Guild examples under `examples/`, bilingual READMEs and tutorials under `docs/`, and multi-pod TCP gRPC integration tests under `test/integration/`.
- Apache License 2.0 (`LICENSE`).
