PROTO_DIR   := proto/tracker
PROTO_FILES := $(PROTO_DIR)/tracker.proto
MODULE      := github.com/sevkio/livetrack-grpc

GRPC_ADDR   ?= localhost:50051
HTTP_ADDR   ?= :8080

.PHONY: proto deps run-server run-gateway run-client run-demo build lint clean

## proto: Regenerate Go code from .proto files
proto:
	protoc \
		--go_out=. \
		--go_opt=paths=source_relative \
		--go-grpc_out=. \
		--go-grpc_opt=paths=source_relative \
		$(PROTO_FILES)
	@echo "✓ proto generated"

## deps: Download Go module dependencies
deps:
	go mod tidy
	@echo "✓ deps ready"

## build: Compile all binaries to ./bin/
build:
	go build -o bin/server  ./cmd/server
	go build -o bin/gateway ./cmd/gateway
	go build -o bin/client  ./cmd/client
	@echo "✓ binaries in ./bin/"

## run-server: Start the gRPC server (port 50051)
run-server:
	GRPC_ADDR=$(GRPC_ADDR) go run ./cmd/server

## run-gateway: Start the HTTP gateway (port 8080)
run-gateway:
	GRPC_ADDR=$(GRPC_ADDR) HTTP_ADDR=$(HTTP_ADDR) go run ./cmd/gateway

## run-client: Run the full demo (all 4 gRPC patterns)
run-client:
	GRPC_ADDR=$(GRPC_ADDR) go run ./cmd/client -mode=demo

## run-simulate: Simulate a single courier (id=courier-X steps=20)
run-simulate:
	GRPC_ADDR=$(GRPC_ADDR) go run ./cmd/client -mode=simulate -id=$(id) -steps=$(steps)

## run-watch: Watch a single courier's live feed
run-watch:
	GRPC_ADDR=$(GRPC_ADDR) go run ./cmd/client -mode=watch -id=$(id)

## lint: Run golangci-lint if available
lint:
	@golangci-lint run ./... 2>/dev/null || go vet ./...

## clean: Remove built binaries
clean:
	rm -rf bin/
