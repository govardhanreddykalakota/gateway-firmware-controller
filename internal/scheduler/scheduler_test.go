package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/store"
)

type fakeSimulator struct {
	mu      sync.Mutex
	nudged  []string
	failFor map[string]int // deviceID -> HTTP status (0 = network error)
}

func (f *fakeSimulator) ListDevices(_ context.Context, _ string) ([]store.DeviceSeed, error) {
	return nil, nil
}

func (f *fakeSimulator) SendConnectionRequest(_ context.Context, deviceID string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nudged = append(f.nudged, deviceID)
	if status, ok := f.failFor[deviceID]; ok {
		return status, errors.New("simulated nudge error")
	}
	return http.StatusAccepted, nil
}

func newTestCampaign(t *testing.T, st *store.Store, maxConcurrent int, threshold float64, count int, now time.Time) {
	t.Helper()
	seeds := make([]store.DeviceSeed, count)
	for i := 0; i < count; i++ {
		seeds[i] = store.DeviceSeed{
			DeviceID:        fmt.Sprintf("GW-%03d", i+1),
			FirmwareVersion: "1.0.0",
		}
	}
	err := st.CreateCampaign(context.Background(), store.Campaign{
		ID:                      "camp-1",
		TargetVersion:           "2.0.0",
		ImageURL:                "https://cdn.example.com/fw-2.0.0.bin",
		FilterCurrentVersion:    "1.0.0",
		MaxConcurrent:           maxConcurrent,
		FailureThresholdPercent: threshold,
		Status:                  store.CampaignRunning,
		CreatedAt:               now,
	}, seeds)
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}
}

func TestSchedulerEnforcesMaxConcurrentAndHandlesNudgeErrors(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:", 5000)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	newTestCampaign(t, st, 3, 50, 10, now)

	sim := &fakeSimulator{
		failFor: map[string]int{
			"GW-001": http.StatusNotFound,            // permanent -> FAILED
			"GW-002": http.StatusInternalServerError, // transient -> reverted to PENDING
		},
	}
	cfg := config.Default()
	sched := New(st, sim, cfg, nil, nil).WithClock(func() time.Time { return now })

	if err := sched.Tick(ctx); err != nil {
		t.Fatalf("tick 1 failed: %v", err)
	}

	if len(sim.nudged) != 3 {
		t.Fatalf("expected exactly 3 nudges (maxConcurrent=3), got %d", len(sim.nudged))
	}

	d1, _ := st.GetDevice(ctx, "camp-1", "GW-001")
	d2, _ := st.GetDevice(ctx, "camp-1", "GW-002")
	d3, _ := st.GetDevice(ctx, "camp-1", "GW-003")
	if d1.State != store.StateFailed {
		t.Errorf("expected GW-001 FAILED on 404, got %s", d1.State)
	}
	if d2.State != store.StatePending {
		t.Errorf("expected GW-002 reverted to PENDING on 500, got %s", d2.State)
	}
	if d3.State != store.StateNotified {
		t.Errorf("expected GW-003 NOTIFIED, got %s", d3.State)
	}
}

func TestSchedulerTimeoutsSafeVsUnsafeRetries(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:", 5000)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	newTestCampaign(t, st, 10, 99, 3, now)

	cfg := config.Default()
	cfg.Retries.MaxNotifyRetries = 1
	cfg.Retries.MaxDownloadSendRetries = 1

	// Place GW-001 in NOTIFIED, GW-002 in DOWNLOAD_SENT, GW-003 in ACCEPTED (all expired).
	expired := now.Add(-1 * time.Second).UnixMilli()
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='NOTIFIED', state_deadline=? WHERE device_id='GW-001'`, expired)
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='DOWNLOAD_SENT', command_key='k2', state_deadline=? WHERE device_id='GW-002'`, expired)
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='ACCEPTED', command_key='k3', state_deadline=? WHERE device_id='GW-003'`, expired)

	res, err := st.SweepExpiredDeadlines(ctx, now, cfg)
	if err != nil {
		t.Fatalf("sweep 1 failed: %v", err)
	}
	if res.Retries[store.StateNotified] != 1 || res.Retries[store.StateDownloadSent] != 1 || res.Timeouts[store.StateAccepted] != 1 {
		t.Fatalf("unexpected sweep 1 result: %+v", res)
	}

	d1, _ := st.GetDevice(ctx, "camp-1", "GW-001")
	d2, _ := st.GetDevice(ctx, "camp-1", "GW-002")
	d3, _ := st.GetDevice(ctx, "camp-1", "GW-003")
	if d1.State != store.StatePending || d1.NotifyRetries != 1 {
		t.Errorf("expected GW-001 retried to PENDING (retries=1), got %s (%d)", d1.State, d1.NotifyRetries)
	}
	if d2.State != store.StatePending || d2.DownloadSendRetries != 1 || d2.CommandKey != "" {
		t.Errorf("expected GW-002 retried to PENDING with cleared key, got %+v", d2)
	}
	// ACCEPTED must NEVER retry -> immediate TIMED_OUT.
	if d3.State != store.StateTimedOut {
		t.Errorf("expected GW-003 TIMED_OUT without retry, got %s", d3.State)
	}

	// Expire GW-001 and GW-002 a second time -> retries exhausted -> TIMED_OUT.
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='NOTIFIED', state_deadline=? WHERE device_id='GW-001'`, expired)
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='DOWNLOAD_SENT', command_key='k2b', state_deadline=? WHERE device_id='GW-002'`, expired)

	res2, err := st.SweepExpiredDeadlines(ctx, now, cfg)
	if err != nil {
		t.Fatalf("sweep 2 failed: %v", err)
	}
	if res2.Timeouts[store.StateNotified] != 1 || res2.Timeouts[store.StateDownloadSent] != 1 {
		t.Fatalf("expected both exhausted to TIMED_OUT, got %+v", res2)
	}
}

func TestCircuitBreakerHaltsAfterMinSampleSize(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:", 5000)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer st.Close()

	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	newTestCampaign(t, st, 2, 20.0, 10, now)

	cfg := config.Default()
	cfg.Scheduler.MinSampleSize = 4
	sim := &fakeSimulator{}
	sched := New(st, sim, cfg, nil, nil).WithClock(func() time.Time { return now })

	// 2 FAILED out of 3 terminal (66.7% > 20%), but terminal (3) < minSampleSize (4) -> must NOT halt yet.
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='FAILED' WHERE device_id IN ('GW-001','GW-002')`)
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='SUCCEEDED' WHERE device_id='GW-003'`)
	if err := sched.Tick(ctx); err != nil {
		t.Fatalf("tick 1 failed: %v", err)
	}
	c, _ := st.GetCampaign(ctx, "camp-1")
	if c.Status != store.CampaignRunning {
		t.Fatalf("expected RUNNING before minSampleSize, got %s", c.Status)
	}

	// Add 1 more SUCCEEDED -> terminal=4 (>= minSampleSize), failureRate=50% > 20% -> must HALT!
	_, _ = st.DB().Exec(`UPDATE campaign_devices SET state='SUCCEEDED' WHERE device_id='GW-004'`)
	if err := sched.Tick(ctx); err != nil {
		t.Fatalf("tick 2 failed: %v", err)
	}
	c, _ = st.GetCampaign(ctx, "camp-1")
	if c.Status != store.CampaignHalted || c.HaltReason == "" {
		t.Fatalf("expected HALTED with reason, got status=%s reason=%q", c.Status, c.HaltReason)
	}
}

func TestCrashRecoveryAndCompletion(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "controller.db")
	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)

	st1, err := store.Open(ctx, dbPath, 5000)
	if err != nil {
		t.Fatalf("open store 1: %v", err)
	}
	newTestCampaign(t, st1, 2, 50.0, 4, now)

	cfg := config.Default()
	sim1 := &fakeSimulator{}
	sched1 := New(st1, sim1, cfg, nil, nil).WithClock(func() time.Time { return now })

	// Dispatch first 2 devices, then simulate controller crash (close DB).
	if err := sched1.Tick(ctx); err != nil {
		t.Fatalf("tick before crash failed: %v", err)
	}
	if len(sim1.nudged) != 2 {
		t.Fatalf("expected 2 nudged before crash, got %d", len(sim1.nudged))
	}
	_ = st1.Close()

	// Reopen DB on fresh controller instance.
	st2, err := store.Open(ctx, dbPath, 5000)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer st2.Close()

	// First 2 devices finish while controller restarts.
	_, _ = st2.DB().Exec(`UPDATE campaign_devices SET state='SUCCEEDED', state_deadline=NULL WHERE device_id IN ('GW-001','GW-002')`)

	sim2 := &fakeSimulator{}
	sched2 := New(st2, sim2, cfg, nil, nil).WithClock(func() time.Time { return now.Add(5 * time.Second) })
	if err := sched2.Tick(ctx); err != nil {
		t.Fatalf("tick after restart failed: %v", err)
	}
	if len(sim2.nudged) != 2 {
		t.Fatalf("expected remaining 2 devices dispatched after restart, got %d", len(sim2.nudged))
	}

	// Mark remaining 2 terminal -> next tick marks campaign COMPLETED.
	_, _ = st2.DB().Exec(`UPDATE campaign_devices SET state='SUCCEEDED', state_deadline=NULL WHERE device_id IN ('GW-003','GW-004')`)
	if err := sched2.Tick(ctx); err != nil {
		t.Fatalf("completion tick failed: %v", err)
	}
	c, _ := st2.GetCampaign(ctx, "camp-1")
	if c.Status != store.CampaignCompleted {
		t.Fatalf("expected COMPLETED, got %s", c.Status)
	}
}
