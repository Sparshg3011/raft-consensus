.PHONY: build test race cover cluster stop clean proto fmt vet check

# CGO is off so the binary is static and does not depend on the host's libc.
GO := CGO_ENABLED=0 go

build:
	$(GO) build -o bin/raftnode ./cmd/raftnode

test:
	$(GO) test ./...

# The race detector needs cgo, so it gets its own recipe.
race:
	go test -race ./...

cover:
	$(GO) test -coverprofile=coverage.out ./internal/...
	go tool cover -func=coverage.out | tail -1

fmt:
	gofmt -l -w .

vet:
	$(GO) vet ./...

# What CI runs.
check: fmt vet race

# Start a 3-node cluster on localhost. Logs land in ./data/<node>.log.
cluster: build
	./scripts/cluster.sh start

stop:
	./scripts/cluster.sh stop

# Regenerate the gRPC code. Only needed after editing proto/raft.proto.
proto:
	protoc --go_out=. --go_opt=module=github.com/Sparshg3011/raft-consensus \
	       --go-grpc_out=. --go-grpc_opt=module=github.com/Sparshg3011/raft-consensus \
	       proto/raft.proto

clean:
	./scripts/cluster.sh stop 2>/dev/null || true
	rm -rf bin data coverage.out
