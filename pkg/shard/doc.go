// Package shard provides lightweight distributed entity sharding for Go.
//
// It lets applications address stateful actors (entities) by a stable string ID
// and communicate with them location-transparently across pods. Each entity ID
// hashes deterministically to a 1-based shard (1..NumberOfShards), and the
// control plane ensures that at most one instance of any entity is alive at a
// time across the cluster.
//
// Key concepts:
//   - EntityTypeKey and TopicTypeKey bind a logical name, MessageCodec, and
//     shard hash function to a Go message type.
//   - Sharding hosts assigned shards, runs entities (with idle passivation) and
//     cluster singletons, and routes outbound messages using a cached
//     shard-to-pod assignment table.
//   - EntityRef (obtained via EntityRefFor) sends Ask (request/response), Tell
//     (fire-and-forget), TellAck (enqueue-acknowledged tell), TellStream,
//     AskStream, and AskDuplex messages to an entity with transparent retries.
//   - Broadcaster fans out messages to every pod hosting a TopicTypeKey.
//   - Storage, Pods, PodsHealth, ShardManagerClient, MessageCodec, and metrics
//     interfaces make every infrastructure dependency pluggable.
//
// For local development and unit tests, NewLocalSharding constructs an
// in-process single-pod runtime backed by MemoryStorage and LocalPods.
package shard
