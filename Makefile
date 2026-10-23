BIN      := bin
CMDS     := broker producer consumer verifier kafkactl bench
MODULE   := github.com/IIITH-2025-27/Distributed_Kafka
PROTO_GEN_GO      := google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.1
PROTO_GEN_GO_GRPC := google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.4.0

.PHONY: all tools proto deps build test test-short test-race vet clean cluster-up cluster-down

all: proto build

## tools: install the protoc Go plugins (one time)
tools:
	go install $(PROTO_GEN_GO)
	go install $(PROTO_GEN_GO_GRPC)

## proto: generate Go code from proto/kafka.proto into proto/kafkapb/
proto:
	protoc --go_out=. --go_opt=module=$(MODULE) \
	       --go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
	       proto/kafka.proto

## deps: download modules and write go.sum
deps:
	go mod tidy

## build: compile every command into bin/
build:
	@mkdir -p $(BIN)
	@for c in $(CMDS); do echo "go build ./cmd/$$c"; go build -o $(BIN)/$$c ./cmd/$$c || exit 1; done

test:
	go test ./...

test-short:
	go test -short ./...

test-race:
	go test -race ./...

vet:
	go vet ./...

clean:
	rm -rf $(BIN) data logs run experiments/raw

cluster-up: build
	scripts/cluster.sh start

cluster-down:
	scripts/cluster.sh stop
