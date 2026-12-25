# 06. Rebalancing and Troubleshooting

English | [简体中文](../zh-CN/06-rebalancing-and-troubleshooting.md)

[← Configuration and Operations](05-configuration-and-operations.md) · [Documentation Index](../README.md)

This chapter explains how `shard` keeps clusters balanced without breaking single-writer guarantees, how rolling upgrades behave, and how to diagnose common runtime errors.

## How Rebalancing Works

The `ShardManager` maintains shard assignments independently for each `Role`:

1. **Unassigned shards first**: When pods join or restart, shards with no owner are placed immediately onto healthy pods.
2. **Gradual evening out**: Once every shard has an owner, periodic rebalances move at most `RebalanceRate` (default `2%`) of shards per cycle to prevent thrashing.
3. **Safe handoff (single-writer guarantee)**:
   - The manager pings involved pods before moving a shard.
   - It calls **`UnassignShards` on the old pod first**, draining and stopping that shard's local entities and singletons.
   - It calls **`AssignShards` on the new pod** *only* for shards whose unassignment succeeded.

Because the old pod drains completely before the new pod takes ownership, the same entity never runs concurrently on two pods.

## Rolling Upgrades

Each pod advertises `Config.ServerVersion`. When the manager detects multiple versions within the same `Role`:

- **Regular rebalancing pauses** so old pods do not shuffle shards unnecessarily during a deploy.
- **Unassigned shards go to the highest-version pods first**, gradually shifting traffic onto the new release as old pods terminate.
- Once all remaining pods share the same version, normal balanced rebalancing resumes automatically.

## Failure Detection and Self-Healing

1. When a pod cannot reach a peer during `Ask`, `TellAck`, or streaming, `GrpcPods` translates the failure into `PodUnavailableError`.
2. The sender reports the peer via `ShardManagerClient.NotifyUnhealthyPod` and retries transparently.
3. The manager checks the reported pod using `PodsHealth.IsAlive`.
   - If the pod is still alive (e.g., transient network blip), it is kept.
   - If confirmed dead, the manager unregisters it and reassigns its shards to healthy pods.
4. Independently, `PodHealthCheckInterval` (default `1m`) periodically sweeps all registered pods.

## Handling Errors Correctly

Distinguish between **typed business errors** returned by your entity and **cluster/transport errors** raised by `shard`:

```go
reply, err := shard.Ask[guild.Msg, []string](ctx, ref, guild.Join{UserID: "u1"})
if err != nil {
	var fullErr *guild.GuildFullError
	switch {
	case errors.As(err, &fullErr):
		// Business error from entity logic; do not blindly retry.
	case shard.IsClusterError(err):
		// Cluster error: inspect sentinel errors with errors.Is.
		if errors.Is(err, shard.ErrMailboxFull) {
			// Apply backpressure or shed load.
		}
	default:
		// Plain unregistered error string from the entity.
	}
}
```

### Common cluster sentinel errors

| Error | Typical cause | Action |
|---|---|---|
| `ErrAskTimeout` | Entity took longer than `AskTimeout` / `ctx` deadline, or pod was unreachable until timeout. | Check handler latency, mailbox depth, and target pod health. |
| `ErrMailboxFull` | Bounded mailbox reached `MailboxCapacity`. | Increase `MailboxCapacity`, optimize handler throughput, or enable `Concurrency > 1` where safe. |
| `ErrPodUnavailable` | Target pod gRPC endpoint refused connections or died. | Wait for retry/self-healing; check pod logs and `PodsHealth`. |
| `ErrStreamCancelled` | Active stream was interrupted by a rebalance or pod loss. | Use `AskStreamAutoRestart` / `AskDuplexAutoRestart` or reopen from the last cursor. |
| `ErrEntityInterrupted` | Entity stopped (unassign/shutdown) while handling a message. | Safe to retry if idempotent; mark critical mutations with `UninterruptibleMessage`. |
| `ErrMessageDiscarded` | Entity was not running and `LoadEntity` returned `false`. | Expected when admission control rejects activation. |
| `ErrSerialization` | Codec failed to encode/decode a message, reply, stream item, or error. | Verify every concrete type is registered with identical tags on all pods. |
| `ErrEntityNotManagedByThisPod` | Request hit a pod that does not currently own the target shard. | Normally retried automatically by `EntityRef`; if persistent, verify `NumberOfShards` and `Role` match across pods. |
| `ErrInvalidShardID` | Custom `ShardIDFunc` returned a value outside `1..NumberOfShards`. | Fix the hash function to always return `1 <= id <= numberOfShards`. |

## FAQ & Quick Diagnostics

**Why did `AssignShards` / `UnassignShards` fail with `FailedPrecondition`?**
The request's `role` did not match the receiving pod's `Config.Role`. Verify role configuration and ensure pods in different roles do not share the same advertised `SelfHost:ShardingPort`.

**Why are entities restarting slowly during shutdown?**
Check `cleanup` hooks and cluster singletons: both must respect `ctx.Done()` so draining completes within `EntityTerminationTimeout`.

**Does the data plane stop if the Shard Manager restarts?**
No. Pods cache the shard assignment table locally and talk directly over gRPC. Existing shards continue handling traffic uninterrupted while the manager recovers from `Storage`.
