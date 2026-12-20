// Package redis implements a Redis-backed shard.Storage provider.
//
// Pod registrations are stored in a shared Redis hash using a Lua script for
// atomic replacement, while per-role shard assignments are stored in role-scoped
// hashes and broadcast to subscribers via Redis Pub/Sub.
package redis
