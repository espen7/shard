module github.com/espen7/shard/pkg/storage/redis

go 1.26.0

require (
	github.com/espen7/shard v0.2.0
	github.com/redis/go-redis/v9 v9.24.1
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	go.uber.org/atomic v1.12.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/espen7/shard => ../../..
