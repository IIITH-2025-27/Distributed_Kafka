# Multi-stage build: generate the protobuf code and compile every command
# with Go 1.22, then ship the binaries, configs and scripts in a small image.
FROM golang:1.22-alpine AS build
RUN apk add --no-cache protobuf protobuf-dev make bash
RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.1 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.4.0
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN make proto && CGO_ENABLED=0 make build

FROM alpine:3.20
RUN apk add --no-cache bash curl python3
WORKDIR /app
COPY --from=build /src/bin/ /app/bin/
COPY configs/ /app/configs/
COPY scripts/ /app/scripts/
ENV PATH=/app/bin:$PATH
EXPOSE 9092 19092 8080
CMD ["broker", "--config", "configs/docker/broker-0.yaml"]
