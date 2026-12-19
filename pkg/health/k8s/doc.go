// Package k8s implements shard.PodsHealth backed by the Kubernetes API.
//
// PodsHealth caches lookup results for a short TTL, deduplicates concurrent
// checks with singleflight, and fails open conservatively on transient API
// errors so temporary control-plane blips do not cause healthy pods to be
// evicted.
package k8s
