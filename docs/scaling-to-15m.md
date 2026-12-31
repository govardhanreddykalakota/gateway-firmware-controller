# Scaling to 5–15 Million Broadband Gateways

This note outlines how the controller architecture evolves from a single-node Go + SQLite instance (1k–10k devices) to a multi-instance carrier-grade platform managing **5–15 million Fiber and Fixed Wireless (FWA) gateways**. The core state machine (`PENDING → NOTIFIED → DOWNLOAD_SENT → ACCEPTED → SUCCEEDED/FAILED/TIMED_OUT`), `commandKey` correlation, and idempotency invariants remain intact; four infrastructure boundaries change.

---

## 1. Replacing the Direct REST "Nudge" (`connection-request`)

Direct controller-to-gateway HTTP nudges do not scale to 15M residential devices:
- **CGNAT & Firewall Traversal**: Fixed Wireless (5G/LTE) and many residential fiber gateways sit behind Carrier-Grade NAT—the controller cannot open an inbound TCP connection to them.
- **Socket Churn & Thundering Herds**: Millions of outbound HTTP nudges create ephemeral port exhaustion, TLS handshake storms, and synchronized download spikes.

**Target hybrid transport:**
1. **Pull-Based Piggybacking on Periodic Informs (Default for Mass Campaigns)**: Gateways already check in every 6–24 hours (or jittered inside local 2–5 AM maintenance windows). Marking a device eligible and delivering `DOWNLOAD` on its next periodic inform eliminates 15M outbound nudges and naturally flattens traffic across time zones. *(Our prototype already implements this opportunistic `PERIODIC` path.)*
2. **Persistent Bidirectional Messaging (TR-369 / USP over MQTT or WebSockets)** for urgent security patches and on-demand diagnostics: Gateways hold lightweight outbound connections to horizontally scaled MQTT/USP broker clusters (e.g., EMQX, HiveMQ, or AWS IoT Core). Controllers publish wake/download messages to device topics—solving CGNAT, decoupling reachability, and providing native backpressure.
3. **Legacy Fallback**: Retain rate-limited, regionally sharded HTTP/STUN/XMPP nudges only for older TR-069/CWMP gateways lacking USP support.

---

## 2. Multi-Instance Controller & Partitioned State

At 15M gateways, steady-state periodic informs (~700 RPS at 6h intervals) can surge to **20,000–50,000+ RPS** during maintenance windows or post-outage reconnect storms:
- **Stateless Go Ingress Tier**: Horizontally scaled, stateless Go controller pods behind L7 load balancers (no sticky sessions). Go's low memory overhead (~2 KB goroutines) and fast cold-start minimize pod count and absorb reconnect storms with predictable p99 latency.
- **Sharded Operational State Store**: Replace single-file SQLite with a horizontally partitioned database (Spanner, CockroachDB, DynamoDB, or Citus/sharded PostgreSQL) partitioned by `hash(device_id)` (or `region + device_id`). Every state transition becomes a single-shard **atomic conditional update (CAS)** keyed on `(campaign_id, device_id, expected_state)` and `commandKey`, keeping duplicate/out-of-order callbacks across instances strictly idempotent.
- **Canary Rings & Hierarchical Concurrency**:
  - Replace one flat queue with progressive **canary rings** (`0.1% → 1% → 10% → 100%`) stratified by hardware model, firmware revision, and access technology (Fiber vs. FWA).
  - Enforce `maxConcurrent` **hierarchically** via distributed token buckets: global cap, **per-CDN-POP cap** (protecting regional download bandwidth), and **per-OLT / per-FWA-cell-sector cap** (never rebooting an entire fiber PON or cell tower simultaneously).
- **Partitioned Timeout Sweeps**: Replace global deadline scans with shard-local indexed sweeps (`(shard_id, state_deadline)`) or delayed timer queues owned by each partition's scheduler worker.

---

## 3. Tracking, Recording & Reporting (During and After the Campaign)

**Decouple the transactional hot path from real-time dashboards and historical analytics (CQRS):**

```text
[15M Gateways (USP/MQTT + Periodic)]
          │
          ▼
[Stateless Go Ingress & Sharded Scheduler] ──► [Sharded OLTP Store (Current State Only)]
          │
          │  (Transactional Outbox / CDC: immutable state-transition events)
          ▼
   [Kafka / PubSub]
     ├──► [Flink / Kafka Streams + Redis/Valkey] ──► O(1) Live Progress & Per-Model Circuit Breakers
     └──► [ClickHouse / BigQuery / Iceberg]      ──► Audit History & Python AI / Autonomous Plane
                                                       (calls Go Operator API to pause/adjust rings)
```

- **Hot Path (OLTP)**: Stores *only* the current `(campaign_id, device_id)` state, `commandKey`, retry counters, and deadline. **Never** run `SELECT state, COUNT(*) GROUP BY state` over 15M rows on the transactional DB.
- **During the Campaign (Live Tracking & Smart Circuit Breakers)**:
  - Every state transition emits an immutable event (`DeviceStateTransitioned`, `TransferCompleted`, `TimeoutExpired`) to Kafka via transactional outbox/CDC.
  - A stream processor maintains real-time materialized counters in Redis/Valkey sliced by **campaign, state, hardware model, region, and access type**. `GET /campaigns/{id}` reads pre-aggregated counters in O(1) ms.
  - **Multi-dimensional Circuit Breakers** evaluate rolling failure rates per hardware model and region—automatically pausing a failing model's ring (e.g., spiking `faultCode=9010` or boot reverts) while healthy models continue.
  - Infrastructure health (RPS, p99 latency, status codes, broker lag, CDN 5xx) flows to Prometheus/OpenTelemetry.
- **After the Campaign (Audit & Autonomous Intelligence)**:
  - Events sink into a columnar OLAP/Lakehouse store (ClickHouse, BigQuery, or Parquet/Iceberg on S3) partitioned by `campaign_id` and `date` for compliance audit trails (exact `commandKey`, `faultCode`, download/reboot durations) and post-mortem queries (e.g., p95 reboot duration by hardware revision).
  - A **Python AI / analytics plane** consumes this offline/streaming data for anomaly detection, automated root-cause summaries, and autonomous canary sizing—acting on live campaigns strictly through the Go controller's **Operator API** (`/campaigns`, `/pause`, `/resume`).
