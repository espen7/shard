# shard Documentation

English | [简体中文](README.zh-CN.md)

Welcome to the `shard` documentation. These guides walk you from your first local entity to operating a multi-pod, Redis-backed cluster on Kubernetes.

## Guides

| Chapter | Title | What you will learn |
|---|---|---|
| 01 | [Getting Started](en/01-getting-started.md) | Core concepts, installation, running a local single-pod runtime, and running the multi-pod examples. |
| 02 | [Entities and Codecs](en/02-entities-and-codecs.md) | Defining `EntityTypeKey`, `BehaviorFunc`, entity lifecycles, idle passivation, admission control, and choosing between `JSONCodec`, `ProtoCodec`, and `UniformCodec`. |
| 03 | [Messaging and Streaming](en/03-messaging-and-streaming.md) | `EntityRef` (`EntityRefFor`), request/response (`Ask`), fire-and-forget (`Tell`, `TellAck`), server/client/bidirectional streaming, backpressure, cancellation, and auto-restarting streams. |
| 04 | [Topics, Singletons, and Interceptors](en/04-topics-singletons-interceptors.md) | Broadcasting with `TopicTypeKey` / `Broadcaster`, cluster singletons (`RegisterSingleton`), `EntityInterceptor`, and `ConcurrentMessage` / `UninterruptibleMessage`. |
| 05 | [Configuration and Operations](en/05-configuration-and-operations.md) | Pod, Manager, gRPC, Redis, and Kubernetes health configuration, standalone `shard-manager` CLI flags, metrics hooks, and graceful shutdown. |
| 06 | [Rebalancing and Troubleshooting](en/06-rebalancing-and-troubleshooting.md) | Safe shard handoffs, rolling-upgrade version awareness, self-healing, error handling (`errors.As` vs `IsClusterError`), and common troubleshooting tips. |

## Architecture

- [Architecture Overview (English)](architecture.md)
- [架构总览（简体中文）](architecture.zh-CN.md)
