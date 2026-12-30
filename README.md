# grpc-taskq

A small gRPC task queue in Go. Clients submit work over gRPC, a pool of worker
goroutines runs it, and a server-streaming RPC pushes every state change back to
whoever is watching.

I wrote it as a compact, readable example of the patterns I reach for in
backend services: a bounded worker pool, fan-out to subscribers, context-driven
cancellation, and a graceful shutdown that drains in-flight work.

## Design

```
Submit ─▶ jobs channel ─▶ [worker 1..N] ─▶ handler ─▶ state: RUNNING/DONE/FAILED
                                   │
                                   └─▶ publish ─▶ Watch subscribers (server stream)
```

- **Worker pool** — `New(ctx, workers, buffer, handler)` starts N goroutines that
  drain a buffered job channel. The buffer bounds how many tasks can wait before
  `Submit` applies back-pressure.
- **Fan-out** — each `Watch` call subscribes to a buffered channel. A subscriber
  that falls behind drops updates instead of stalling a worker (the server never
  blocks on a slow client).
- **Cancellation** — workers and the demo handler honour `context`; cancelling
  the root context stops the pool.
- **Graceful shutdown** — on SIGINT/SIGTERM the server stops accepting calls
  (`GracefulStop`) and waits for workers to finish before exiting.
- **Counters** — `queued/running/done/failed` are tracked with `atomic` and
  exposed via the `Stats` RPC.

## API (`proto/taskq.proto`)

| RPC | Type | Purpose |
|---|---|---|
| `Submit` | unary | enqueue a task, returns it `QUEUED` |
| `Get` | unary | current state of one task |
| `Watch` | server stream | every state change, optional kind filter |
| `Stats` | unary | queue counters |

## Run

```sh
make build
./bin/server -workers 4 &            # or: go run ./cmd/server
./bin/client watch &                 # stream state changes
./bin/client submit email "hello"    # -> t-1 QUEUED -> RUNNING -> DONE "HELLO"
./bin/client submit job "boom"       # -> FAILED (the demo handler fails on "boom")
./bin/client stats
```

Regenerate the gRPC code after editing the proto with `make gen` (needs `protoc`
plus `protoc-gen-go` and `protoc-gen-go-grpc`). Container build: `docker build -t taskq .`

## Tests

`make test` — covers submit→done, failure accounting, and the Watch kind filter,
all through the public API with a fake handler.
