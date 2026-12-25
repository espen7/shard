# 06. 再均衡、滚动升级与排障

[English](../en/06-rebalancing-and-troubleshooting.md) | 简体中文

[← 配置与运维部署](05-configuration-and-operations.md) · [文档中心](../README.zh-CN.md)

本章介绍 `shard` 如何在不破坏单写者保证的前提下保持集群均衡、滚动升级的行为规则，以及常见运行时错误的排查方法。

## 再均衡工作原理

`ShardManager` 按 `Role` 独立维护分片分配表：

1. **优先放置未分配分片**：当 Pod 加入或重启时，没有归属的分片会立即被分配到健康节点。
2. **平滑均衡**：当所有分片均已归属后，周期性再均衡每轮最多迁移 `RebalanceRate`（默认 `2%`）比例的分片，防止抖动。
3. **安全移交（单写者保证）**：
   - 迁移前先对相关 Pod 进行存活探测。
   - **先向旧 Pod 调用 `UnassignShards`**，排空并停止该分片上的本地实体与单例。
   - 仅对成功卸载的分片，才向新 Pod 调用 **`AssignShards`**。

由于旧 Pod 完全排空后新 Pod 才会接管，同一实体不会同时在两个节点上运行。

## 滚动升级

每个 Pod 会上报自身的 `Config.ServerVersion`。当 Manager 检测到同一 `Role` 内存在多个版本时：

- **暂停常规再均衡**，避免发布期间旧节点之间发生无意义的分片抖动。
- **未分配分片优先分配给最高版本的 Pod**，随着旧节点逐步下线，流量平滑过渡到新版本。
- 当集群中所有存活 Pod 版本一致后，常规再均衡自动恢复。

## 故障检测与自愈

1. 当 Pod 在 `Ask`、`TellAck` 或流式通信中无法连接目标节点时，`GrpcPods` 会将底层错误转换为 `PodUnavailableError`。
2. 发送方通过 `ShardManagerClient.NotifyUnhealthyPod` 上报异常节点并自动透明重试。
3. Manager 调用 `PodsHealth.IsAlive` 复核目标节点状态：
   - 若节点仍存活（例如瞬时网络抖动），则保留该节点。
   - 若确认节点已下线，则将其注销并将分片重新分配到存活节点。
4. 此外，`PodHealthCheckInterval`（默认 `1m`）会定期全量巡检所有已注册 Pod。

## 正确区分业务错误与集群错误

请区分实体逻辑返回的**强类型业务错误**与 `shard` 产生的**集群/传输层错误**：

```go
reply, err := shard.Ask[guild.Msg, []string](ctx, ref, guild.Join{UserID: "u1"})
if err != nil {
	var fullErr *guild.GuildFullError
	switch {
	case errors.As(err, &fullErr):
		// 实体业务逻辑返回的错误，不应盲目重试。
	case shard.IsClusterError(err):
		// 集群错误：使用 errors.Is 匹配哨兵错误。
		if errors.Is(err, shard.ErrMailboxFull) {
			// 执行背压或限流保护。
		}
	default:
		// 实体返回的未注册普通错误字符串。
	}
}
```

### 常见集群哨兵错误

| 错误 | 常见原因 | 处理建议 |
|---|---|---|
| `ErrAskTimeout` | 实体处理超过 `AskTimeout` / `ctx` 截止时间，或目标 Pod 持续不可达直至超时。 | 检查 handler 耗时、邮箱积压及目标 Pod 健康状态。 |
| `ErrMailboxFull` | 有界邮箱达到 `MailboxCapacity` 上限。 | 调大 `MailboxCapacity`、优化处理耗时，或在安全前提下提高 `Concurrency`。 |
| `ErrPodUnavailable` | 目标 Pod 的 gRPC 端口拒绝连接或进程已退出。 | 等待自动重试与故障自愈；排查 Pod 日志与 `PodsHealth`。 |
| `ErrStreamCancelled` | 进行中的流因再均衡或节点失联而中断。 | 使用 `AskStreamAutoRestart` / `AskDuplexAutoRestart` 或携带最后游标重连。 |
| `ErrEntityInterrupted` | 消息处理途中实体因分片卸载或节点关闭而停止。 | 幂等操作可安全重试；关键写入可实现 `UninterruptibleMessage`。 |
| `ErrMessageDiscarded` | 实体未运行且 `LoadEntity` 返回了 `false`。 | 准入控制拦截的预期行为。 |
| `ErrSerialization` | 编解码器序列化/反序列化失败。 | 检查所有具体类型是否在全部 Pod 上以相同标签注册。 |
| `ErrEntityNotManagedByThisPod` | 请求命中了当前不持有目标分片的 Pod。 | 通常会被 `EntityRef` 自动重试；若持续出现，检查各 Pod 的 `NumberOfShards` 与 `Role` 是否一致。 |
| `ErrInvalidShardID` | 自定义 `ShardIDFunc` 返回了超出 `1..NumberOfShards` 的值。 | 修正哈希函数，确保返回值满足 `1 <= id <= numberOfShards`。 |

## 常见问题（FAQ）

**为什么 `AssignShards` / `UnassignShards` 返回 `FailedPrecondition`？**
请求中的 `role` 与目标 Pod 配置的 `Config.Role` 不一致。请检查 `Role` 配置，并确保不同 `Role` 的 Pod 不要复用同一个 `SelfHost:ShardingPort`。

**为什么节点关闭时停止较慢？**
请检查实体的 `cleanup` 钩子与集群单例逻辑：两者都必须及时响应 `ctx.Done()`，以确保在 `EntityTerminationTimeout` 内完成排空。

**Shard Manager 重启会导致数据面中断吗？**
不会。各 Pod 本地缓存了分片路由表并直接通过 gRPC 互访。在 Manager 从 `Storage` 恢复期间，已分配分片上的业务流量会继续正常处理。
