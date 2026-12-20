# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
