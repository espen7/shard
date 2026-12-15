.PHONY: fmt vet test test-integration bench build proto tidy

fmt:
	gofmt -s -w .

vet:
	go vet ./...

test:
	go test -race -count=1 ./...

test-integration:
	go test -race -tags=integration -count=1 ./...

bench:
	go test -run=^$$ -bench=. -benchmem ./pkg/shard ./pkg/grpc

build:
	go build ./...

proto:
	go generate ./...

tidy:
	go mod tidy
