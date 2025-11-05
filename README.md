[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/1tQYVu8h)
# Backend Engineering Assignment — Real-Time Trade Clearing & Analytics Engine
Please submit the Google Form once the assignment is completed.

 [Submit Here](https://docs.google.com/forms/d/e/1FAIpQLSfUngCIE4Bqdtq6wTMJTRQ4g2bbzSw7dt3yFiTWIpFd1Q8sog/viewform)


Estimated candidate effort: 6–12 hours (hard, production-level task).
**Primary skills tested:** system design, API design, concurrency, databases, streaming, performance, reliability, security, testing.

---

### 1. Objective (one sentence)

Design and implement a scalable backend service that ingests streamed trade orders (via HTTP + WebSocket), performs matching/clearing for a simplified exchange, persists trade history and order book snapshots, exposes low-latency APIs and metrics for real-time analytics, and demonstrates robustness under load and failure.

---

### 2. Suggested stack (candidates may choose alternatives but must justify)

* **Language:** Go, Java, or Node.js.
* **Database(s):** Relational (Postgres) plus a fast KV store (Redis). Candidates may use only Postgres if they justify tradeoffs.
* **Messaging/Streaming:** Kafka / NATS / Redis Streams (or in-memory simulated queue for single-node impl).
* **Containerization:** Docker.
* **Observability:** Prometheus-compatible metrics + basic logging.
* **Testing:** Unit tests + basic load tests (k6, artillery, or a simple script).

---

### 3. High-level features (must implement)

* **Order ingestion**
    * HTTP `POST` endpoint for placing orders.
    * WebSocket feed for receiving market orders (optional for candidate — but at least one streaming ingestion mechanism required) using the Binance’s Websockets.
* **Order types supported**
    * Limit orders, Market orders, Cancel order.
    * For Limit orders: price, quantity, side (buy/sell), client\_id.
* **Matching engine**
    * Single-instrument (e.g., `BTC-USD`) order matching engine that:
        * Matches market orders immediately against best available limit orders.
        * Matches limit orders according to price-time priority.
        * Partial fills allowed.
        * Produces executions (trades) with unique trade IDs.
* **Persistence**
    * Persist orders, order state changes, executions/trades, and periodic order-book snapshots.
    * Ensure durability and correctness across restarts.
* **Concurrency & correctness**
    * Must handle concurrent order submissions without double allocation or lost updates.
    * Demonstrate how the engine avoids race conditions (locks, optimistic concurrency, single-threaded matching loop, etc.).
* **Public read APIs**
    # Exchange Backend — Demo & Guide

    This repository contains a compact exchange backend implemented in Go. It demonstrates a pragmatic design for a single-instrument matching engine, persistence, realtime streaming, idempotency, observability, and a small load-test harness.

    This README explains how to build and run the service locally, run unit and load tests, summarizes the design and trade-offs, provides curl examples for all major endpoints, and includes a short load-test report and scaling notes for production.

    Contents
    - How to build & run (local / docker-compose)
    - Tests & load tests
    - Design doc (architecture, concurrency model, recovery, trade-offs)
    - API examples (curl)
    - Short load-test report (results & interpretation)
    - How to scale to multi-node / multi-instrument

    ----

    How to build & run locally (Docker Compose)

    Prerequisites
    - Docker & Docker Compose
    - Go (for running tests or building locally)
    - Optional: k6 for load tests (we provide a Docker fallback)

    Start the stack (Postgres, Redis, service)

    ```bash
    cd /path/to/exchange-backend
    docker-compose down --remove-orphans
    docker-compose up --build -d
    docker-compose ps
    curl -s http://localhost:8080/healthz && echo
    ```

    The service listens on port 8080 by default. `docker-compose` brings up Postgres and Redis which the service depends on.

    Copy-paste quickstart (exact commands)

    If you want a one-shot, copy/paste sequence that anyone can run on macOS (zsh). These commands use the credentials and service names defined in `docker-compose.yml` included in this repository (Postgres user: `user`, password: `password`, DB: `exchange_db`).

    ```bash
    # from repo root
    cd /path/to/valura-backend-assignment-mishraa-G/exchange-backend

    # stop any previous run and start everything
    docker-compose down --remove-orphans
    docker-compose up --build -d

    # wait for the HTTP service to become healthy (poll health endpoint)
    for i in {1..30}; do
      if curl -fsS http://localhost:8080/healthz >/dev/null 2>&1; then
        echo "exchange-service is healthy"
        break
      fi
      echo "waiting for exchange-service... ($i)"
      sleep 1
    done

    # inspect running containers
    docker-compose ps

    # quick sanity test: place a demo order
    curl -i -X POST http://localhost:8080/orders \
      -H "Content-Type: application/json" \
      -d '{"client_id":"demo-client","instrument":"BTC-USD","side":"buy","type":"limit","price":50000,"quantity":0.01}'

    # tail logs
    docker-compose logs -f --tail=200 exchange-service
    ```

    Notes:
    - Postgres credentials (from `docker-compose.yml`):
      - POSTGRES_USER=user
      - POSTGRES_PASSWORD=password
      - POSTGRES_DB=exchange_db
    - Service ports:
      - Postgres -> localhost:5432
      - Redis    -> localhost:6379
      - Exchange -> localhost:8080


    Run the service locally (no Docker)

    ```bash
    # build
    go build -o bin/exchange-service ./
    # run
    ./bin/exchange-service
    # or for development
    go run ./main.go
    ```

    Endpoints (default host: http://localhost:8080)
    - POST /orders — submit an order (async by default)  
    - POST /orders?sync=true — submit and wait for matching/persistence  
    - POST /orders/{order_id}/cancel — cancel an order  
    - GET /orderbook — get top N levels of the orderbook  
    - GET /trades — recent trades  
    - GET /orders/{orderID} — get order state  
    - GET /stream — Server-Sent Events (SSE) stream of trades and orderbook snapshots  
    - GET /metrics — Prometheus metrics

    ----

    How to run tests & load tests

    Unit tests (Go)

    ```bash
    cd /path/to/exchange-backend
    go test ./...            # runs unit tests
    go test ./engine -v      # run engine tests only
    ```

    Load tests (k6)

    We include `load-test/k6_test.js` and a helper script `load-test/run_and_export.sh` which will run k6 locally (if installed) or via Docker and export `summary.json`.

    ```bash
    cd load-test
    chmod +x run_and_export.sh
    ./run_and_export.sh --vus 50 --duration 30s --script k6_test.js
    # after run, view the parsed summary
    python3 print_k6_summary.py summary.json
    ```

    The helper prints a short, human-readable summary. Full sample output (binary JSON) is saved to `load-test/summary.json` when you run the helper.

    ----

    Design doc (1–2 pages)

    Architecture summary

    - API layer (Chi router): receives HTTP requests, performs validation and idempotency checks (Redis), and enqueues commands onto a buffered channel consumed by the engine.
    - Matching engine: single-threaded goroutine that consumes commands sequentially and executes price-time priority matching in memory. This avoids locking complexity and gives deterministic behavior.
    - Persistence worker: the engine hands durable writes (orders/trades) to a background persistence worker via a buffered channel. The worker batches and commits transactions to Postgres with retry/backoff.
    - Streaming: the engine writes events (trades, order updates, snapshots) to a Stream channel. The API forwards those events to SSE clients using a non-blocking, hardened broadcaster (heartbeats, safe sends).
    - Redis: used for idempotency key claims and optional caching of snapshots.

    Concurrency model

    - Single goroutine matching loop: enforces sequential command processing and correctness for price-time priority without locks.
    - Buffered command channel: allows the API to accept bursts of orders without blocking immediately; the engine processes them at core speed.
    - Persistence pipeline: asynchronous hand-off to avoid blocking matching on DB latency; the background worker performs batched DB commits.
    - SSE forwarding: non-blocking sends with bounded per-client buffers and drop-on-slow-client policy to protect the engine.

    Recovery strategy

    - On startup the engine reconstructs the in-memory book by loading open/partially-filled orders from Postgres (replay in chronological order) and repopulating the book.
    - Snapshots: the engine can persist orderbook snapshots to Postgres and cache them in Redis for faster recovery (simple admin endpoint used).

    Trade-offs and rationale

    - Simplicity vs. parallelism: a single-threaded engine is simpler and correct by design but limits horizontal scaling for a single instrument. For a single-instrument demo this yields clarity and avoids concurrency race classes.
    - Durability vs. throughput: asynchronous persistence increases throughput but means in-flight events may be lost if the process crashes before the persistence worker writes them. Production systems should add durable handoff (e.g., Redis streams, Kafka, or local write-ahead files) to avoid data loss.
    - Backpressure: the API returns 429 + Retry-After when the engine's command buffer is full to protect the system. Metrics are exposed to tune capacity.

    ----

    API curl examples

    Place an async limit buy order (returns 202 Accepted):

    ```bash
    curl -i -X POST http://localhost:8080/orders \
      -H "Content-Type: application/json" \
      -d '{"client_id":"demo-client","instrument":"BTC-USD","side":"buy","type":"limit","price":50000,"quantity":0.01}'
    ```

    Place a synchronous order (waits for matching/persistence):

    ```bash
    curl -i -X POST "http://localhost:8080/orders?sync=true" \
      -H "Content-Type: application/json" \
      -d '{"client_id":"demo-seller","instrument":"BTC-USD","side":"sell","type":"limit","price":50000,"quantity":0.01}'
    ```

    Idempotency example (send same Idempotency-Key twice):

    ```bash
    IDEMP="demo-key-$(date +%s)"
    curl -i -X POST http://localhost:8080/orders \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: $IDEMP" \
      -d '{"client_id":"A","instrument":"BTC-USD","side":"buy","type":"limit","price":50010,"quantity":0.001}'

    # repeat same request with same key -> 409 Conflict
    curl -i -X POST http://localhost:8080/orders \
      -H "Content-Type: application/json" \
      -H "Idempotency-Key: $IDEMP" \
      -d '{"client_id":"A","instrument":"BTC-USD","side":"buy","type":"limit","price":50010,"quantity":0.001}'
    ```

    Cancel an order:

    ```bash
    curl -i -X POST http://localhost:8080/orders/<ORDER_ID>/cancel
    ```

    Fetch orderbook top levels:

    ```bash
    curl -s http://localhost:8080/orderbook | jq .
    ```

    Subscribe to SSE stream (example: use the resilient client included):

    ```bash
    python3 load-test/sse_client.py --url http://localhost:8080/stream
    ```

    Metrics (Prometheus):

    ```bash
    curl -s http://localhost:8080/metrics | egrep 'exchange_engine_command_queue_depth|exchange_enqueue_rejects_total|exchange_orders_received_total|exchange_sse_clients_connected'
    ```

    ----

    Short load-test report (one page)

    Location of raw data: `load-test/summary.json` (created by `load-test/run_and_export.sh`). Use `load-test/print_k6_summary.py` to pretty-print the summary.

    Test configuration used for baseline results (example):
    - Script: `load-test/k6_test.js` (sends order submissions)  
    - VUs: 50  
    - Duration: 30s  

    Key results (sample run)
    - Total requests: 121,315  
    - Achieved rate: ~4,043 req/s  
    - Average request latency (http_req_duration): ~1.98 ms  
    - p95 latency: ~4.4 ms  
    - Checks (response validity): all checks passed in the run (every response included order_id and returned 201/202)  

    Interpretation

    - The engine and API sustained a multi-thousand requests-per-second burst for a short duration using a single process and Postgres. The p95 latency remained low (single-digit milliseconds), demonstrating the advantage of keeping matching logic in-memory and offloading persistence.
    - Under sustained heavy load, enqueue rejections (429) can occur — this is intentional backpressure. Use the `exchange_enqueue_rejects_total` and `exchange_engine_command_queue_depth` Prometheus metrics to observe and tune buffer sizes.

    Notes about failures and reliability

    - The current persistence path is asynchronous: while it increases throughput it introduces a small window where accepted orders reside only in memory or the persistence queue and could be lost if the process crashes before the persistence worker flushes them. For production, add a durable handoff (Redis stream, Kafka, or local write-ahead file) so pending events survive process restarts.

    ----

    How to scale this design to multi-node / multi-instrument in production (short blueprint)

    1) Shard by instrument (recommended)
    - Run one matching engine per instrument or per instrument partition. This keeps the single-threaded simplicity and correctness while allowing horizontal scaling across instruments.
    - Use a routing layer (API gateway or coordinator) that routes orders for a given instrument to the responsible engine instance.

    2) Durable handoff & persistence
    - Instead of in-memory handoff, push persistence events to a durable stream (Kafka, Redis Streams, or a replicated queue). Persistence workers consume the stream and commit to Postgres (or a distributed DB) in order.

    3) Multi-node state & snapshots
    - Periodic snapshots of the in-memory orderbook should be saved and replicated; complement with replay of events from the durable stream to reconstruct state after failover.

    4) High-availability & leader election
    - For an instrument group, run an active-standby pair with leader election (e.g., via etcd/consul or a coordination topic in Kafka). The standby replays the durable stream to remain warm.

    5) Monitoring & autoscaling
    - Use Prometheus metrics (engine queue depth, enqueue rejects, p95/p99 latencies) to drive autoscaling of frontends and to trigger alerts when backpressure increases.

    6) Multi-tenant DB & partitioning
    - Partition trades and orders by instrument, date, or shard key. Consider using a time-series/analytical store (ClickHouse) for historical queries and a transactional store (Postgres) for durability.

    ----

    Where to find things in this repo
    - API: `api/handlers.go`  
    - Matching engine: `engine/engine.go` and tests `engine/engine_test.go`  
    - Persistence: `persistence/postgres.go`, `persistence/redis.go`  
    - Metrics: `metrics/metrics.go`  
    - Load test: `load-test/k6_test.js`, `load-test/run_and_export.sh`, `load-test/print_k6_summary.py`  
    - Resilient SSE client: `load-test/sse_client.py`  
    - Demo script: `demo/DEMO_SCRIPT_UPDATED.md`

    ----

    If you want, I can also:
    - Add a Postman collection file to `/demo` containing the example requests.  
    - Produce a `demo/run_demo.sh` that runs the core curl scenarios and collects `summary.json`.  
    - Generate a short slide deck PDF extracted from the design doc lines above.

    Questions or next steps? Open an issue or ask here and I’ll help wire it up.
