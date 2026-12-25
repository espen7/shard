.PHONY: fmt vet lint test test-integration bench build proto tidy

MODULES := . pkg/storage/redis pkg/health/k8s cmd/shard-manager examples

fmt:
	gofmt -s -w .

vet:
	@for m in $(MODULES); do \
		echo ">>> go vet ($$m)"; \
		(cd "$$m" && go vet ./...) || exit 1; \
	done

lint:
	@for m in $(MODULES); do \
		echo ">>> golangci-lint ($$m)"; \
		(cd "$$m" && golangci-lint run --config="$(CURDIR)/.golangci.yml" ./...) || exit 1; \
	done

test:
	@for m in $(MODULES); do \
		echo ">>> go test -race ($$m)"; \
		(cd "$$m" && go test -race -count=1 ./...) || exit 1; \
	done

test-integration:
	(cd pkg/storage/redis && go test -race -tags=integration -count=1 ./...)

bench:
	go test -run=^$$ -bench=. -benchmem ./pkg/shard ./pkg/grpc

build:
	@for m in $(MODULES); do \
		echo ">>> go build ($$m)"; \
		(cd "$$m" && go build ./...) || exit 1; \
	done

proto:
	go generate ./...

tidy:
	@for m in $(MODULES); do \
		echo ">>> go mod tidy ($$m)"; \
		(cd "$$m" && go mod tidy) || exit 1; \
	done
