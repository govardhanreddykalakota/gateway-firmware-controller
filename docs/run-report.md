# Campaign Run Report

Live validation against the unmodified Python simulator (`simulator/device_simulator.py`) via Docker Compose with default realistic timings (`DEVICE_COUNT=1000`, `SEED=42`, `OLD_VERSION=1.0.0`, download `2–20s`, reboot `5–240s`, periodic inform `300s`, `P_DUPLICATE=0.05`, `P_LATE=0.05`, `LATE_EXTRA_SEC=600`).

---

## Run 1: Circuit-Breaker Auto-Halt (Surprising Latency-Skew Finding)

- **Parameters**: `maxConcurrent: 500`, `failureThresholdPercent: 25`, initial `min_sample_size: 20`
- **Outcome**: Campaign `camp-06ad2b1e3ddc3274` auto-halted at **13.4s**:
  ```text
  status: HALTED
  haltReason: "failure rate 95.00% exceeded threshold 25.00% (sample=20)"
  ```
- **Why this happened (Fast-Failure vs. Slow-Success Skew)**:
  - Dispatching 500 gateways immediately produced ~19 instant `REJECTED(UNSUPPORTED_IMAGE)` failures within ~2–3 seconds, whereas healthy gateways require `7–260s` to download and reboot.
  - Consequently, the first 20 terminal devices were `19 FAILED` and `1 SUCCEEDED` (95% failure rate), even though 478 healthy gateways were actively downloading/rebooting in `ACCEPTED`.
  - Restarting the controller (`docker compose restart controller`) while `HALTED` preserved exact state (`inFlight=447`, `terminal=51`, `PENDING=502`) with zero additional dispatches.
- **Tuning Action Taken**: Increased `scheduler.min_sample_size` in [`config.yaml`](../config.yaml) from `20` to `100` so slow-rebooting healthy gateways enter the terminal sample before the circuit breaker evaluates.

---

## Run 2: Full 1,000-Device Completion + Pause/Resume + Mid-Campaign Restart

- **Campaign ID**: `camp-f64359e2baf2d546`
- **Parameters**: `targetVersion: "2.0.0"`, `maxConcurrent: 300`, `failureThresholdPercent: 25`, `min_sample_size: 100`
- **Duration**: **10m 27s** (`createdAt: 17:40:02.317Z` → `updatedAt: 17:50:29.629Z`)
- **Fault Injection During Run**:
  - `t=10.1s`: `POST /campaigns/{id}/pause` (`200 OK`) → resumed at `t=13.1s` (`200 OK`).
  - `t=38.1s`: `docker compose restart controller` while `298` devices were `ACCEPTED`, `2` `NOTIFIED`, and `660` `PENDING`. Controller returned healthy in `0.6s` with zero lost state (`inFlight=300`, `terminal=41`).

### Final State Counts vs. Simulator Ground Truth (`GET /_admin/summary`)

| Controller State | Count | Simulator Profile Breakdown (`SEED=42`) | Match |
|---|---:|---|:-:|
| `SUCCEEDED` | **848** | `healthy` (815) + `no_tc` (33) = **848** (`versions["2.0.0"] = 848`) | Exact |
| `FAILED` | **104** | `fault` (45) + `reject` (36) + `revert` (23) = **104** | Exact |
| `TIMED_OUT` | **48** | `offline` = **48** | Exact |
| `PENDING` / `NOTIFIED` / `DOWNLOAD_SENT` / `ACCEPTED` | **0** | — | Exact |
| **Total** | **1,000** | **1,000** (`failureRatePercent = 15.20%`) | **100%** |

### Key Prometheus Metrics Captured at Completion

```text
controller_campaign_failure_rate_percent{campaign_id="camp-f64359e2baf2d546"} 15.2
controller_http_requests_total{direction="inbound",endpoint="device_inform",method="POST",status_code="200"} 2799
controller_http_requests_total{direction="inbound",endpoint="device_command_response",method="POST",status_code="200"} 653
controller_http_requests_total{direction="outbound",endpoint="connection_request",method="POST",status_code="202"} 631
controller_http_requests_total{direction="outbound",endpoint="connection_request",method="POST",status_code="network_error"} 1
controller_duplicate_callbacks_total{endpoint="device_inform"} 57
controller_duplicate_callbacks_total{endpoint="device_command_response"} 39
controller_late_transfer_complete_total 27
controller_retries_total{from_state="NOTIFIED"} 95
controller_retries_total{from_state="DOWNLOAD_SENT"} 2
controller_timeouts_total{from_state="NOTIFIED"} 48
```

---

## Notable Observations

1. **Opportunistic `PERIODIC` Piggybacking Saved ~37% of Outbound Nudges**:
   - Only `631` outbound `connection-request` calls were needed across 1,000 gateways (including `95` retries for offline devices). Hundreds of `PENDING` gateways received their `DOWNLOAD` command directly during their scheduled `PERIODIC` inform without requiring a wake-up nudge.
2. **Mid-Campaign Restart Absorbed Cleanly**:
   - The `0.6s` container restart caused `2` in-flight `DOWNLOAD_SENT` responses to be missed; both were safely retried via `DOWNLOAD_SENT_TIMEOUT_RETRY` (`controller_retries_total{from_state="DOWNLOAD_SENT"} 2`) and completed cleanly.
3. **Simulator `busy: 20` After Campaign `COMPLETED`**:
   - At completion, `/_admin/summary` still showed `busy: 20`. These were `late` profile devices that had already rebooted onto `2.0.0`, reported `BOOT` (allowing our controller to confirm `SUCCEEDED` and free their concurrency slots immediately), and were still sleeping `60–600s` before emitting their delayed `TRANSFER_COMPLETE`.
4. **Concurrency Cap Held Strictly**:
   - Across all 30+ progress polls, `inFlight` never exceeded `maxConcurrent = 300`, and 98%+ of `/inform` and `/command-response` requests completed in `< 5 ms`.
