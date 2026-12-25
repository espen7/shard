# shard 文档中心

[English](README.md) | 简体中文

欢迎阅读 `shard` 使用文档。本系列教程将带你从第一个本地实体开始，逐步掌握多 Pod、Redis 存储与 Kubernetes 生产部署的完整实践。

## 教程目录

| 章节 | 标题 | 内容摘要 |
|---|---|---|
| 01 | [快速入门](zh-CN/01-getting-started.md) | 核心概念、安装要求、单机内存运行时以及如何运行仓库内置的多 Pod 示例。 |
| 02 | [实体与编解码器](zh-CN/02-entities-and-codecs.md) | 定义 `EntityTypeKey`、`BehaviorFunc`、实体生命周期、空闲钝化、加载准入，以及 `JSONCodec` / `ProtoCodec` / `UniformCodec` 选型。 |
| 03 | [消息通信与流式传输](zh-CN/03-messaging-and-streaming.md) | `EntityRef`（`EntityRefFor`）、请求/响应（`Ask`）、发后即忘（`Tell`、`TellAck`）、服务端/客户端/双向流、背压、取消语义与自动续传流。 |
| 04 | [广播主题、集群单例与拦截器](zh-CN/04-topics-singletons-interceptors.md) | 使用 `TopicTypeKey` / `Broadcaster` 广播、注册集群单例（`RegisterSingleton`）、全局与实体级 `EntityInterceptor` 以及消息特性接口。 |
| 05 | [配置与运维部署](zh-CN/05-configuration-and-operations.md) | Pod、Manager、gRPC、Redis 与 Kubernetes 健康检查配置，独立 `shard-manager` CLI 参数，指标接口与优雅退出。 |
| 06 | [再均衡、滚动升级与排障](zh-CN/06-rebalancing-and-troubleshooting.md) | 安全分片移交、滚动升级版本感知、故障自愈、错误处理（`errors.As` 与 `IsClusterError`）及常见问题排查。 |

## 架构文档

- [架构总览（简体中文）](architecture.zh-CN.md)
- [Architecture Overview (English)](architecture.md)
