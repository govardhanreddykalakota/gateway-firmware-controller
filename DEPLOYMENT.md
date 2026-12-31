# Deployment & Operations Guide

Step-by-step instructions to build, run, monitor, and verify the Gateway Firmware Upgrade Controller locally via **Docker Compose** and on the **AWS Free Tier (EC2)**.

---

## 1. Local Deployment (Docker Compose)

### Prerequisites
- Docker Desktop (macOS/Windows) or Docker Engine + Compose plugin (Linux)
- `curl` (for interacting with the Operator API)
- No local Go or Python installation is required.

### 1.1 Start the Stack
From the repository root:

```bash
# Minimal mode: controller (:8080) + simulator (:9000)
docker compose up -d --build

# Observability mode: adds Prometheus UI (:9090) scraping controller:8080/metrics every 5s
docker compose --profile observability up -d --build
```

Verify both services are healthy:

```bash
docker compose ps
curl -sf http://localhost:8080/healthz
# Expected: {"status":"ok"}
```

### 1.2 Customize Fleet Size & Seed
The simulator defaults to `DEVICE_COUNT=1000` and `SEED=42`. Override via environment variables:

```bash
# Example: 5,000 simulated gateways with default seed
DEVICE_COUNT=5000 docker compose up -d --build

# Example: 10,000 gateways with a different seed
DEVICE_COUNT=10000 SEED=99 docker compose up -d --build
```

### 1.3 Run and Control a Campaign
Create and start a firmware upgrade campaign:

```bash
curl -s -X POST http://localhost:8080/campaigns \
  -H "Content-Type: application/json" \
  -d '{
    "targetVersion": "2.0.0",
    "imageUrl": "https://cdn.example.com/firmware/gw-2.0.0.bin",
    "deviceFilter": { "currentVersion": "1.0.0" },
    "maxConcurrent": 300,
    "failureThresholdPercent": 25
  }'
```

Copy the returned `"id"` (e.g., `camp-f64359e2baf2d546`) to monitor or control the campaign:

```bash
# Check progress, per-state counts, and failure rate
curl -s http://localhost:8080/campaigns/<campaign_id>

# Pause new dispatches (in-flight upgrades continue to resolve)
curl -s -X POST http://localhost:8080/campaigns/<campaign_id>/pause

# Resume a PAUSED or operator-cleared HALTED campaign
curl -s -X POST http://localhost:8080/campaigns/<campaign_id>/resume
```

### 1.4 Verify Mid-Campaign Restart Recovery
While a campaign is `RUNNING`:

```bash
docker compose restart controller
curl -sf http://localhost:8080/healthz
curl -s http://localhost:8080/campaigns/<campaign_id>
```

The controller reopens `/data/controller.db` (SQLite WAL on the `controller_data` volume), resumes dispatching `PENDING` devices, and continues correlating in-flight `commandKey` callbacks without data loss.

### 1.5 View Metrics & Logs
- **Raw Prometheus metrics**:
  ```bash
  curl -s http://localhost:8080/metrics | grep '^controller_'
  ```
- **Prometheus Graph UI** (when started with `--profile observability`):
  Open `http://localhost:9090` → **Graph** tab and run:
  - `controller_device_state_count` (live device counts per state)
  - `controller_campaign_failure_rate_percent` (live failure rate %)
  - `sum by (direction, endpoint, status_code) (controller_http_requests_total)` (requests by endpoint & status code)
  - `controller_duplicate_callbacks_total` / `controller_late_transfer_complete_total` / `controller_retries_total`
- **Structured JSON logs**:
  ```bash
  docker compose logs -f controller
  ```

### 1.6 Inspect the SQLite Database Locally
Copy a snapshot of the WAL database out of the container (`data/` is gitignored):

```bash
mkdir -p data
docker compose cp controller:/data/controller.db ./data/controller.db
docker compose cp controller:/data/controller.db-wal ./data/controller.db-wal 2>/dev/null || true
```

Open `data/controller.db` in VS Code using the **SQLite Viewer** extension, or query via CLI:

```bash
sqlite3 data/controller.db "SELECT id, status, halt_reason FROM campaigns;"
sqlite3 data/controller.db "SELECT state, COUNT(*) FROM campaign_devices GROUP BY state;"
```

### 1.7 Run Unit & API Tests
```bash
docker run --rm -v "$PWD":/app -w /app -e CGO_ENABLED=0 golang:1.23-alpine go test -v ./...
```

### 1.8 Stop & Clean Up
```bash
# Stop containers (keeps SQLite data volume)
docker compose down

# Stop containers and wipe SQLite database for a fresh run
docker compose down -v
```

---

## 2. AWS Free Tier Deployment (EC2)

The static Go controller (~25–35 MB RAM) and Python simulator (~60–100 MB RAM) run comfortably on a 1 GB RAM AWS Free Tier EC2 instance (`t3.micro`, `t2.micro`, or ARM64 Graviton `t4g.micro`).

### Step 1: Launch an EC2 Instance
1. Open the **AWS Console → EC2 → Launch Instance**.
2. **AMI**: **Amazon Linux 2023** (recommended) or **Ubuntu Server 24.04 LTS**.
3. **Instance Type**: `t3.micro` / `t2.micro` (x86_64) or `t4g.micro` (ARM64) — our multi-stage `Dockerfile` builds natively for either architecture.
4. **Storage**: Default `8 GB` `gp3` EBS volume (Free Tier allows up to 30 GB).
5. **Security Group (Inbound Rules)**:
   - TCP `22` (SSH) — Source: **My IP**
   - TCP `8080` (Controller Operator API & `/metrics`) — Source: **My IP**
   - *(Optional)* TCP `9090` (Prometheus UI) — Source: **My IP**
   - *(Keep port `9000` private inside the Docker network unless you want to query `/_admin/summary` directly.)*

### Step 2: Install Docker & Docker Compose Plugin
SSH into your instance (`ssh -i <key.pem> ec2-user@<EC2_PUBLIC_IP>` or `ubuntu@<EC2_PUBLIC_IP>`):

**On Amazon Linux 2023:**
```bash
sudo dnf update -y
sudo dnf install -y docker git
sudo systemctl enable --now docker
sudo usermod -aG docker ec2-user

sudo mkdir -p /usr/local/lib/docker/cli-plugins
sudo curl -SL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-$(uname -m)" \
  -o /usr/local/lib/docker/cli-plugins/docker-compose
sudo chmod +x /usr/local/lib/docker/cli-plugins/docker-compose
```

**On Ubuntu 24.04 LTS:**
```bash
sudo apt-get update -y
sudo apt-get install -y docker.io docker-compose-v2 git
sudo systemctl enable --now docker
sudo usermod -aG docker ubuntu
```

Log out and SSH back in so the `docker` group membership takes effect, then verify:

```bash
docker --version && docker compose version
```

### Step 3: Clone & Start the Application
```bash
git clone https://github.com/govardhanreddykalakota/gateway-firmware-controller.git
cd gateway-firmware-controller

# Start controller + simulator (or add --profile observability for Prometheus on :9090)
docker compose up -d --build
```

Verify from your local machine:

```bash
curl -sf http://<EC2_PUBLIC_IP>:8080/healthz
```

Start a campaign against the EC2 instance:

```bash
curl -s -X POST http://<EC2_PUBLIC_IP>:8080/campaigns \
  -H "Content-Type: application/json" \
  -d '{
    "targetVersion": "2.0.0",
    "imageUrl": "https://cdn.example.com/firmware/gw-2.0.0.bin",
    "deviceFilter": { "currentVersion": "1.0.0" },
    "maxConcurrent": 300,
    "failureThresholdPercent": 25
  }'
```

### Step 4: Persistence & Tuning Notes for 1 GB Instances
- **Persistence**: `controller_data:/data` persists SQLite WAL files on the instance's EBS disk, and `restart: unless-stopped` ensures containers come back automatically after an EC2 reboot.
- **Configuration**: Edit [`config.yaml`](config.yaml) or pass env overrides (`SERVER_ADDR`, `SQLITE_PATH`, `SIMULATOR_URL`) in `docker-compose.yml` to adjust timeouts, retries, or `min_sample_size`.
- **10,000-device stress tests on 1 GB RAM**: The Go controller stays under ~50 MB RAM, while the Python simulator holds 10,000 `asyncio` tasks; adding a 1 GB swap file (`sudo fallocate -l 1G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile`) provides extra headroom during `docker build` and 10k-device runs.

### Step 5: Teardown (Avoid Ongoing Charges)
When finished evaluating:
```bash
docker compose down -v
```
Then stop or terminate the EC2 instance in the AWS Console.
