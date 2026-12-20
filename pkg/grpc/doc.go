// Package grpc provides gRPC transport implementations for shard.
//
// It exposes both the control-plane service (ManagerServer and ManagerClient
// implementing ShardManagerService) and the data-plane service (ShardingServer
// and GrpcPods implementing ShardingService). Both servers register gRPC Server
// Reflection, and ManagerServer also registers standard gRPC Health Checking.
//
// ShardingServer validates that AssignShards and UnassignShards requests match
// the pod's configured Role, rejecting mismatches with codes.FailedPrecondition.
// GrpcPods pools connections per pod and maps transport errors to shard cluster
// errors so senders can retry and report unhealthy pods automatically.
package grpc
