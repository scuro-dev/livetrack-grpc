# livetrack-grpc

Real-time courier location tracking platform built with **Go**, **gRPC**, and **Fiber**.

Demonstrates all four gRPC communication patterns through a practical courier-tracking domain.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         livetrack-grpc                          │
│                                                                 │
│  ┌──────────────┐   gRPC (all 4 patterns)   ┌───────────────┐   │
│  │  HTTP Gateway│ ◄────────────────────────► │  gRPC Server  │  │
│  │  (Fiber :8080)│                           │  (:50051)     │  │
│  └──────┬───────┘                           └───────┬───────┘   │
│         │  REST / SSE                               │           │
│         │                                    ┌──────▼───────┐  │
│  ┌──────▼──────────────────────┐             │  In-Memory   │  │
│  │  Browser / curl / Postman  │             │  Store       │   │
│  └─────────────────────────────┘             │  (locations  │  │
│                                              │   + subs)    │  │
│  ┌──────────────┐                           └──────────────┘  │
│  │  CLI Client  │ ◄── gRPC ──────────────────────────────────► │
│  │  (cmd/client)│                                              │
│  └──────────────┘                                              │
└─────────────────────────────────────────────────────────────────┘
```

---

## gRPC Patterns Demonstrated

| # | Pattern | RPC | Description |
|---|---------|-----|-------------|
| 1 | **Unary** | `GetCourierLocation` | Single request → single response |
| 2 | **Unary** | `ListCouriers` | Snapshot of all active couriers |
| 3 | **Client-streaming** | `UpdateLocation` | Courier device streams GPS updates |
| 4 | **Server-streaming** | `WatchCourier` | Live feed for one courier → SSE |
| 5 | **Bidirectional** | `WatchAll` | Client sends filter commands, server streams all events |

---

## Quick Start

### Prerequisites

- Go 1.22+
- `protoc` + `protoc-gen-go` + `protoc-gen-go-grpc`

```bash
brew install protobuf
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

### Run locally (3 terminals)

```bash
# Terminal 1 — gRPC server
make run-server

# Terminal 2 — HTTP gateway
make run-gateway

# Terminal 3 — full demo (all 4 patterns)
make run-client
```

### Run with Docker Compose

```bash
# Server + gateway only
docker compose up --build

# Include the demo client
docker compose --profile demo up --build
```

---

## HTTP Gateway Endpoints

| Method | Path | gRPC | Description |
|--------|------|------|-------------|
| `GET` | `/couriers` | `ListCouriers` (unary) | List active couriers as JSON |
| `GET` | `/couriers/:id/location` | `GetCourierLocation` (unary) | Last known location |
| `GET` | `/couriers/:id/watch` | `WatchCourier` (server-stream) | SSE stream for one courier |
| `GET` | `/couriers/watch-all` | `WatchAll` (bidi-stream) | SSE stream for all couriers |
| `POST` | `/couriers/:id/simulate` | `UpdateLocation` (client-stream) | Simulate courier movement |

### Example curl commands

```bash
# List active couriers
curl http://localhost:8080/couriers

# Get last location
curl http://localhost:8080/couriers/courier-1/location

# Simulate movement (20 steps from Istanbul)
curl -X POST http://localhost:8080/couriers/courier-1/simulate \
  -H 'Content-Type: application/json' \
  -d '{"steps":20,"start_lat":41.0082,"start_lng":28.9784,"interval_ms":300}'

# Live feed via SSE
curl -N http://localhost:8080/couriers/courier-1/watch

# All couriers live feed
curl -N http://localhost:8080/couriers/watch-all
```

---

## CLI Client Modes

```bash
# Full demo — exercises all patterns
go run ./cmd/client -mode=demo

# Simulate courier movement (client-streaming)
go run ./cmd/client -mode=simulate -id=courier-X -steps=30

# Watch one courier (server-streaming)
go run ./cmd/client -mode=watch -id=courier-X

# Watch all couriers (bidi-streaming)
go run ./cmd/client -mode=watch-all

# Unary queries
go run ./cmd/client -mode=list
go run ./cmd/client -mode=get -id=courier-X
```

---

## Project Structure

```
livetrack-grpc/
├── proto/tracker/
│   ├── tracker.proto          # service + message definitions
│   ├── tracker.pb.go          # generated
│   └── tracker_grpc.pb.go     # generated
├── store/
│   └── store.go               # thread-safe in-memory store + pub/sub fan-out
├── server/
│   └── server.go              # gRPC server (all 4 patterns)
├── gateway/
│   └── gateway.go             # Fiber HTTP → gRPC bridge + SSE
├── client/
│   └── client.go              # reusable gRPC client helpers
├── cmd/
│   ├── server/main.go
│   ├── gateway/main.go
│   └── client/main.go
├── Makefile
├── docker-compose.yml
└── Dockerfile.{server,gateway,client}
```

---

## Regenerating proto code

```bash
make proto
```
