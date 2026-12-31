# Gateway Firmware Upgrade Controller

A lightweight, crash-recoverable broadband device management controller written in Go that orchestrates asynchronous firmware upgrade campaigns across 1,000–10,000 simulated home gateways over REST/JSON.

- **Deployment & Operations Guide (Docker & AWS Free Tier)**: [`DEPLOYMENT.md`](DEPLOYMENT.md)
- **Configuration & Tuning**: [`config.yaml`](config.yaml)
- **Live 1,000-Device Run Report**: [`docs/run-report.md`](docs/run-report.md)
- **Architecture Scaling Note (5–15M Devices)**: [`docs/scaling-to-15m.md`](docs/scaling-to-15m.md)

---

## Architecture

```mermaid
flowchart LR
    OP["Operator (curl / UI)"] -->|"POST/GET /campaigns\n/pause, /resume"| API["Go HTTP API (:8080)"]
    GW["Simulated Gateways (:9000)\n1,000-10,000 CPEs"] -->|"POST /devices/{id}/inform\nPOST /devices/{id}/command-response"| API
    API --> SM["State Machine Engine\n(Atomic SQLite Tx)"]
    SM --> DB[("SQLite WAL\n/data/controller.db")]
    SCHED["Mini-Scheduler (1s tick)\nDispatch • Timeouts • Circuit Breaker"] --> DB
    SCHED -->|"GET /devices?version=\nPOST /connection-request"| GW
    API --> PROM["Prometheus /metrics"]
    SCHED --> PROM
```

### Tech Stack & Footprint
- **Go 1.23 (`CGO_ENABLED=0`)**: Single static binary (~20 MB Alpine image, ~25–35 MB runtime RAM), runs natively on both AMD64 and ARM64 (Apple Silicon / AWS Graviton `t4g.nano`/`t4g.micro`).
- **SQLite in WAL Mode (`modernc.org/sqlite`)**: Pure-Go ACID storage with zero external broker/DB containers. Survives mid-campaign restarts cleanly via a mounted Docker/EBS volume.
- **Prometheus + Structured JSON Logs (`log/slog`)**: Exposes inbound/outbound HTTP counts and latencies by endpoint type and status code, plus per-state device gauges and failure rates.

---

## Device State Machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> NOTIFIED : Scheduler claims slot & sends connection-request
    PENDING --> DOWNLOAD_SENT : Opportunistic PERIODIC inform (inFlight < maxConcurrent)
    NOTIFIED --> DOWNLOAD_SENT : Device inform -> DOWNLOAD issued with commandKey
    NOTIFIED --> PENDING : Timeout (notify_retries < max) or campaign paused
    NOTIFIED --> TIMED_OUT : Timeout (notify_retries exhausted)
    DOWNLOAD_SENT --> ACCEPTED : command-response ACCEPTED
    DOWNLOAD_SENT --> PENDING : Timeout or REJECTED(BUSY) (retries < max)
    DOWNLOAD_SENT --> FAILED : command-response REJECTED (permanent)
    DOWNLOAD_SENT --> TIMED_OUT : Timeout (download_send_retries exhausted)
    ACCEPTED --> SUCCEEDED : TRANSFER_COMPLETE (fault=0) or BOOT/PERIODIC on targetVersion
    ACCEPTED --> FAILED : TRANSFER_COMPLETE (fault!=0) or BOOT on oldVersion
    ACCEPTED --> TIMED_OUT : Timeout (360s, never retried)
```

### State & Retry Policy

| State | In-Flight Slot? | Timeout (`config.yaml`) | Retry Behavior | Rationale |
|---|:---:|---|---|---|
| `PENDING` | No | — | — | Queued; respects `next_eligible_at` after `BUSY` backoff. |
| `NOTIFIED` | Yes | `20s` | Up to `2` retries → `TIMED_OUT` | Connection requests are idempotent wake-up nudges; safe to retry. |
| `DOWNLOAD_SENT` | Yes | `20s` | Up to `1` retry (fresh `commandKey`) → `TIMED_OUT` | Gateway has not confirmed download start; safe to retry once. |
| `ACCEPTED` | Yes | `360s` | **None** → `TIMED_OUT` | Gateway may be mid-flash/reboot; re-issuing `DOWNLOAD` risks boot loops. |
| `SUCCEEDED` | No | — | Terminal (immutable) | Confirmed via `TRANSFER_COMPLETE (fault=0)` or `firmwareVersion == targetVersion`. |
| `FAILED` | No | — | Terminal (immutable) | Permanent reject (`UNSUPPORTED_IMAGE`), non-zero `faultCode`, or `BOOT` revert. |
| `TIMED_OUT` | No | — | Terminal (immutable) | Offline gateway or exceeded waiting-state timeout budget. |

*(Note: The simulator does not emit an intermediate `REBOOTING` event between `ACCEPTED` and post-reboot `BOOT`/`TRANSFER_COMPLETE`, so `ACCEPTED` intentionally covers both download and reboot.)*

---

## Key Design Decisions & Trade-Offs

1. **Missing & Late `TRANSFER_COMPLETE` (`firmwareVersion` as Evidence)**:
   - When a device in `ACCEPTED` reports `BOOT` (or `PERIODIC`) on `targetVersion`, it transitions immediately to `SUCCEEDED` (`VERSION_CONFIRMED_ON_BOOT`), freeing its `maxConcurrent` slot instead of blocking for up to 10 minutes (`LATE_EXTRA_SEC=600`).
   - When a device in `ACCEPTED` reports `BOOT` on `oldVersion`, it transitions immediately to `FAILED` (`REVERTED_TO_OLD_VERSION`).
   - **Terminal states are immutable**: if a late `TRANSFER_COMPLETE` arrives later for the same `commandKey`, the controller records `transfer_complete_received = 1`, `fault_code`, and download timestamps for auditability and increments `controller_late_transfer_complete_total` without perturbing counts or circuit-breaker state.
2. **Atomic Idempotency**:
   - Every `/inform` and `/command-response` executes in a single SQLite transaction (`SetMaxOpenConns(1)` + WAL mode eliminates `SQLITE_BUSY` under concurrent goroutines). Duplicate callbacks are no-ops (`200 OK`) and increment `controller_duplicate_callbacks_total`.
3. **Claim-Before-HTTP Concurrency Control**:
   - `ClaimPendingDevices` transitions `PENDING → NOTIFIED` inside a transaction *before* calling `POST /connection-request`. This guarantees `maxConcurrent` is never exceeded and eliminates the race where a fast gateway calls `/inform` before the `202` nudge response returns.
4. **Opportunistic `PERIODIC` Piggybacking**:
   - If a `PENDING` gateway opens a `PERIODIC` session while `RUNNING` and `inFlight < maxConcurrent`, the controller delivers `DOWNLOAD` directly in that session—reducing outbound connection requests by ~37% in our 1,000-device run.
5. **Circuit-Breaker Latency Skew (`min_sample_size: 100`)**:
   - Instant `REJECTED` failures arrive within ~2s while healthy gateways take 7–260s to download and reboot. Setting `min_sample_size: 100` prevents early-rejection survivorship bias from falsely tripping `failureThresholdPercent`.
6. **Cardinality-Safe Prometheus Metrics**:
   - HTTP metrics are labeled by logical `endpoint` (`device_inform`, `device_command_response`, `connection_request`, `campaigns_create`, etc.) rather than raw URL paths containing device/campaign IDs.

---

## Running Locally via Docker Compose

### Prerequisites
- Docker and Docker Compose (`docker compose version`)

### 1. Start Controller & Simulator
```bash
# Minimal footprint (controller :8080 + simulator :9000)
docker compose up -d --build

# Or include Prometheus UI at http://localhost:9090
docker compose --profile observability up -d --build
```

Customize fleet size or seed via environment variables:
```bash
DEVICE_COUNT=5000 SEED=42 docker compose up -d --build
```

### 2. Run a Campaign
```bash
# Create & start campaign
curl -s -X POST http://localhost:8080/campaigns \
  -H "Content-Type: application/json" \
  -d '{
    "targetVersion": "2.0.0",
    "imageUrl": "https://cdn.example.com/firmware/gw-2.0.0.bin",
    "deviceFilter": { "currentVersion": "1.0.0" },
    "maxConcurrent": 300,
    "failureThresholdPercent": 25
  }'

# Check campaign progress (replace <id>)
curl -s http://localhost:8080/campaigns/<id>

# Pause / Resume
curl -s -X POST http://localhost:8080/campaigns/<id>/pause
curl -s -X POST http://localhost:8080/campaigns/<id>/resume

# Test crash recovery mid-campaign
docker compose restart controller

# Inspect Prometheus metrics
curl -s http://localhost:8080/metrics | grep '^controller_'
```

### 3. Run Unit & API Tests
```bash
# Using Docker (no local Go installation required)
docker run --rm -v "$PWD":/app -w /app -e CGO_ENABLED=0 golang:1.23-alpine go test -v ./...

# Or with local Go 1.23+
go test -v ./...
```

---

## Deploying on AWS Free Tier (`t2.micro` / `t3.micro` / `t4g.micro`)

The static Go binary + SQLite WAL + simulator fits comfortably inside a 1 GB RAM AWS free-tier EC2 instance.

1. **Launch an EC2 instance**:
   - AMI: Amazon Linux 2023 or Ubuntu 24.04 LTS (`t3.micro` or `t4g.micro`, 8 GB gp3 EBS).
   - Security Group: Allow inbound TCP `22` (SSH) and `8080` (controller API; restrict to your IP).
2. **Install Docker & Compose plugin** (Amazon Linux 2023):
   ```bash
   sudo dnf update -y && sudo dnf install -y docker git
   sudo systemctl enable --now docker
   sudo usermod -aG docker ec2-user
   sudo mkdir -p /usr/local/lib/docker/cli-plugins
   sudo curl -SL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
     -o /usr/local/lib/docker/cli-plugins/docker-compose
   sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
   # Re-login so docker group takes effect
   ```
3. **Clone and start**:
   ```bash
   git clone https://github.com/govardhanreddykalakota/gateway-firmware-controller.git
   cd gateway-firmware-controller
   docker compose up -d --build
   curl -sf http://localhost:8080/healthz
   ```
   SQLite data persists on the `controller_data` Docker volume backed by the instance's EBS disk, surviving `docker compose restart controller` and instance reboots.

---

## API Reference

| Direction | Method & Path | Description |
|---|---|---|
| Device → Controller | `POST /devices/{deviceId}/inform` | Handles `BOOT`, `CONNECTION_REQUEST`, `PERIODIC`, `TRANSFER_COMPLETE`; returns `{ "commands": [...] }`. |
| Device → Controller | `POST /devices/{deviceId}/command-response` | Handles `ACCEPTED` / `REJECTED` correlated by `commandKey`. |
| Operator → Controller | `POST /campaigns` | Discovers matching devices from simulator once and starts campaign (`201 Created`). |
| Operator → Controller | `GET /campaigns/{id}` | Returns status, per-state counts, in-flight/terminal totals, and failure rate. |
| Operator → Controller | `POST /campaigns/{id}/pause` | Pauses new dispatches while allowing in-flight upgrades to resolve. |
| Operator → Controller | `POST /campaigns/{id}/resume` | Resumes a `PAUSED` or operator-cleared `HALTED` campaign. |
| Ops | `GET /healthz`, `GET /metrics` | Liveness probe and Prometheus scrape endpoint. |
