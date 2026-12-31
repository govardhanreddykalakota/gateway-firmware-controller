# Gateway Firmware Upgrade Controller

A lightweight, crash-recoverable device management controller in Go that orchestrates firmware upgrade campaigns across simulated broadband home gateways over REST/JSON.

## Architecture

- **Language / Runtime**: Go 1.23 (`CGO_ENABLED=0` static binary, low memory footprint for AWS free-tier `t3.nano`/`t3.micro` or local Docker Compose).
- **Persistence**: Pure-Go SQLite (`modernc.org/sqlite`) in WAL mode for ACID state transitions, `commandKey` idempotency, and mid-campaign restart recovery without external broker overhead.
- **Observability**: Prometheus `/metrics` (inbound & outbound HTTP counts/latencies by endpoint and status code, plus per-state device gauges and failure rate) and structured JSON logs (`log/slog`).

### Device State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> NOTIFIED : connection-request sent
    NOTIFIED --> DOWNLOAD_SENT : inform (CONNECTION_REQUEST / PERIODIC) -> DOWNLOAD issued
    NOTIFIED --> PENDING : timeout & retries < maxNotifyRetries
    NOTIFIED --> TIMED_OUT : timeout & retries exhausted
    DOWNLOAD_SENT --> ACCEPTED : command-response ACCEPTED
    DOWNLOAD_SENT --> PENDING : timeout or REJECTED(BUSY) & retries < max
    DOWNLOAD_SENT --> FAILED : command-response REJECTED (permanent)
    DOWNLOAD_SENT --> TIMED_OUT : timeout & retries exhausted
    ACCEPTED --> SUCCEEDED : TRANSFER_COMPLETE (fault=0) or BOOT/PERIODIC on targetVersion
    ACCEPTED --> FAILED : TRANSFER_COMPLETE (fault!=0) or BOOT on oldVersion
    ACCEPTED --> TIMED_OUT : timeout (no retry; unsafe mid-flash/reboot)
```

## Configuration

All tuning parameters live in [`config.yaml`](config.yaml) and can be overridden via environment variables (`CONTROLLER_CONFIG`, `SERVER_ADDR`, `SQLITE_PATH`, `SIMULATOR_URL`).

## Project Layout

```text
cmd/controller/      Entrypoint and graceful shutdown
internal/config/     YAML configuration loader and validation
internal/store/      SQLite (WAL) schema, migrations, and persistence
simulator/           Unmodified Python device simulator + Dockerfile
config.yaml          Documented runtime tuning parameters
```

## Running Tests

Using Docker (no local Go installation required):

```bash
docker run --rm -v "$PWD":/app -w /app -e CGO_ENABLED=0 golang:1.23-alpine \
  sh -c "go test -v ./..."
```

> **Note:** Full Docker Compose, AWS free-tier deployment steps, live campaign run report, and the 5–15M device scaling note will be added as Phases 2–6 are completed.
