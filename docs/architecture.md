# Architecture

English | [简体中文](architecture.zh-CN.md)

`shard` separates cluster membership/rebalancing (control plane) from pod-to-pod entity messaging (data plane).

## Core Components

- **ShardManager (`pkg/manager`)**:
  - Maintains per-`Role` pod membership and `1..NumberOfShards` shard assignments.
  - Recovers pods and assignments from `Storage` on startup after filtering dead pods via `PodsHealth`.
  - Runs rebalancing when pods register/unregister or on `RebalanceInterval`.
  - Guarantees single shard ownership by pinging involved pods, calling `UnassignShards` (draining entities) first, and calling `AssignShards` only for shards whose unassignment succeeded.
  - Protects rolling updates by prioritizing highest-version pods and pausing regular rebalancing while mixed versions are present.

- **Sharding (`pkg/shard`)**:
  - Loads initial assignments from `ShardManagerClient.GetAssignments` (CAS-guarded against concurrent `HandleAssign`/`HandleUnassign`) and watches updates via `Storage.WatchAssignments`.
  - Routes messages directly to the pod owning `ShardID(entityID, NumberOfShards)`. Defaults to `FNV1aShardID`, with `JavaStringShardID` available for mixed-cluster compatibility.
  - Hosts `EntityTypeKey` and `TopicTypeKey` instances via per-type `entityManager`s with sequential or concurrent mailboxes, `MailboxCapacity` limits, `LoadEntity` admission, `ConcurrentMessage` / `UninterruptibleMessage` handling, `EntityInterceptor` hooks, and idle passivation.
  - Manages cluster singletons on the pod holding shard `1` while not shutting down.

- **Transport (`pkg/grpc`)**:
  - Exposes `ShardingService` (`ShardingServer`) and `ShardManagerService` (`ManagerServer`) over gRPC with reflection and standard gRPC health checking.
  - `ShardingServer` rejects `AssignShards` and `UnassignShards` requests whose `role` does not match the pod's configured `Role` (`codes.FailedPrecondition`).
  - `GrpcPods` pools per-pod channels and translates `Unavailable`/`Canceled` errors to `PodUnavailableError` or `ErrStreamCancelled` so senders report unhealthy pods and retry seamlessly.

## Data-Plane Resilience

Pod-to-pod traffic uses the cached assignment table in `Sharding` and direct gRPC channels in `GrpcPods`. If the `ShardManager` restarts or is temporarily unreachable, existing pods continue routing and processing messages for all assigned shards without interruption.
