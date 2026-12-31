package statemachine

import (
	"context"
	"testing"
	"time"

	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/store"
)

func setupEngine(t *testing.T, maxConcurrent int, deviceIDs ...string) (*store.Store, *Engine, *time.Time) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, ":memory:", 5000)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	seeds := make([]store.DeviceSeed, len(deviceIDs))
	for i, id := range deviceIDs {
		seeds[i] = store.DeviceSeed{DeviceID: id, FirmwareVersion: "1.0.0"}
	}
	err = st.CreateCampaign(ctx, store.Campaign{
		ID:                      "camp-1",
		TargetVersion:           "2.0.0",
		ImageURL:                "https://cdn.example.com/fw-2.0.0.bin",
		FilterCurrentVersion:    "1.0.0",
		MaxConcurrent:           maxConcurrent,
		FailureThresholdPercent: 25,
		Status:                  store.CampaignRunning,
		CreatedAt:               now,
	}, seeds)
	if err != nil {
		t.Fatalf("create campaign: %v", err)
	}

	cfg := config.Default()
	eng := NewEngine(st, cfg).WithClock(func() time.Time { return now })
	return st, eng, &now
}

func markNotified(t *testing.T, st *store.Store, deviceID string, now time.Time) {
	t.Helper()
	_, err := st.DB().Exec(`
		UPDATE campaign_devices SET state = 'NOTIFIED', state_deadline = ? WHERE campaign_id = 'camp-1' AND device_id = ?
	`, now.Add(20*time.Second).UnixMilli(), deviceID)
	if err != nil {
		t.Fatalf("mark notified: %v", err)
	}
}

func TestHealthyLifecycleAndDuplicates(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 10, "GW-1")
	markNotified(t, st, "GW-1", *now)

	// 1. Device wakes on CONNECTION_REQUEST -> DOWNLOAD issued.
	res, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-1",
		FirmwareVersion: "1.0.0",
		Event:           EventConnectionRequest,
	})
	if err != nil || len(res.Commands) != 1 || res.NewState != store.StateDownloadSent {
		t.Fatalf("expected DOWNLOAD issued, got res=%+v err=%v", res, err)
	}
	cmdKey := res.Commands[0].CommandKey

	// Duplicate CONNECTION_REQUEST while DOWNLOAD_SENT must NOT re-issue DOWNLOAD.
	dupInform, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-1",
		FirmwareVersion: "1.0.0",
		Event:           EventConnectionRequest,
	})
	if err != nil || len(dupInform.Commands) != 0 || !dupInform.Duplicate {
		t.Fatalf("expected duplicate no-op, got %+v err=%v", dupInform, err)
	}

	// 2. Device accepts command -> ACCEPTED.
	cr, err := eng.HandleCommandResponse(ctx, "GW-1", CommandResponseRequest{
		CommandKey: cmdKey,
		Status:     CommandStatusAccepted,
	})
	if err != nil || cr.NewState != store.StateAccepted || cr.Duplicate {
		t.Fatalf("expected ACCEPTED, got %+v err=%v", cr, err)
	}

	// Duplicate ACCEPTED -> idempotent no-op.
	dupCR, err := eng.HandleCommandResponse(ctx, "GW-1", CommandResponseRequest{
		CommandKey: cmdKey,
		Status:     CommandStatusAccepted,
	})
	if err != nil || !dupCR.Duplicate || dupCR.NewState != store.StateAccepted {
		t.Fatalf("expected duplicate ACCEPTED no-op, got %+v err=%v", dupCR, err)
	}

	// 3. Device finishes reboot and reports TRANSFER_COMPLETE (faultCode=0) -> SUCCEEDED.
	tcRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-1",
		FirmwareVersion: "2.0.0",
		Event:           EventTransferComplete,
		TransferComplete: &TransferCompletePayload{
			CommandKey:   cmdKey,
			FaultCode:    0,
			StartTime:    1700000000.5,
			CompleteTime: 1700000050.25,
		},
	})
	if err != nil || tcRes.NewState != store.StateSucceeded {
		t.Fatalf("expected SUCCEEDED, got %+v err=%v", tcRes, err)
	}

	// Duplicate TRANSFER_COMPLETE -> idempotent no-op.
	dupTC, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-1",
		FirmwareVersion: "2.0.0",
		Event:           EventTransferComplete,
		TransferComplete: &TransferCompletePayload{
			CommandKey:   cmdKey,
			FaultCode:    0,
			StartTime:    1700000000.5,
			CompleteTime: 1700000050.25,
		},
	})
	if err != nil || !dupTC.Duplicate || dupTC.NewState != store.StateSucceeded {
		t.Fatalf("expected duplicate TC no-op, got %+v err=%v", dupTC, err)
	}
}

func TestFaultAndPermanentReject(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 10, "GW-FAULT", "GW-REJECT")
	markNotified(t, st, "GW-FAULT", *now)
	markNotified(t, st, "GW-REJECT", *now)

	// Fault profile: ACCEPTED -> TRANSFER_COMPLETE(faultCode=9010) -> FAILED.
	res, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-FAULT", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	cmdKey := res.Commands[0].CommandKey
	_, _ = eng.HandleCommandResponse(ctx, "GW-FAULT", CommandResponseRequest{CommandKey: cmdKey, Status: CommandStatusAccepted})
	tcRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-FAULT",
		FirmwareVersion: "1.0.0",
		Event:           EventTransferComplete,
		TransferComplete: &TransferCompletePayload{CommandKey: cmdKey, FaultCode: 9010, StartTime: 100, CompleteTime: 150},
	})
	if err != nil || tcRes.NewState != store.StateFailed {
		t.Fatalf("expected FAILED on fault 9010, got %+v err=%v", tcRes, err)
	}
	dev, _ := st.GetDevice(ctx, "camp-1", "GW-FAULT")
	if dev.FaultCode == nil || *dev.FaultCode != 9010 {
		t.Fatalf("expected fault_code=9010 persisted, got %+v", dev.FaultCode)
	}

	// Reject profile: REJECTED(UNSUPPORTED_IMAGE) -> FAILED without retry.
	res2, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-REJECT", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	cr, err := eng.HandleCommandResponse(ctx, "GW-REJECT", CommandResponseRequest{
		CommandKey: res2.Commands[0].CommandKey,
		Status:     CommandStatusRejected,
		Reason:     "UNSUPPORTED_IMAGE",
	})
	if err != nil || cr.NewState != store.StateFailed || cr.Retried {
		t.Fatalf("expected permanent FAILED, got %+v err=%v", cr, err)
	}
}

func TestNoTCAndLateHealthyProfiles(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 10, "GW-LATE-OK")
	markNotified(t, st, "GW-LATE-OK", *now)

	res, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-LATE-OK", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	cmdKey := res.Commands[0].CommandKey
	_, _ = eng.HandleCommandResponse(ctx, "GW-LATE-OK", CommandResponseRequest{CommandKey: cmdKey, Status: CommandStatusAccepted})

	// Device reboots onto 2.0.0 and sends BOOT without TRANSFER_COMPLETE (covers both no_tc and late healthy).
	bootRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-LATE-OK",
		FirmwareVersion: "2.0.0",
		Event:           EventBoot,
	})
	if err != nil || bootRes.NewState != store.StateSucceeded {
		t.Fatalf("expected SUCCEEDED on BOOT with targetVersion, got %+v err=%v", bootRes, err)
	}

	// Late TRANSFER_COMPLETE arrives 5 minutes later -> state stays SUCCEEDED, recorded idempotently.
	lateRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-LATE-OK",
		FirmwareVersion: "2.0.0",
		Event:           EventTransferComplete,
		TransferComplete: &TransferCompletePayload{CommandKey: cmdKey, FaultCode: 0, StartTime: 100, CompleteTime: 140},
	})
	if err != nil || !lateRes.LateTransferComplete || lateRes.NewState != store.StateSucceeded {
		t.Fatalf("expected late TC recorded on SUCCEEDED, got %+v err=%v", lateRes, err)
	}
	dev, _ := st.GetDevice(ctx, "camp-1", "GW-LATE-OK")
	if !dev.TransferCompleteReceived {
		t.Fatal("expected TransferCompleteReceived=true after late TC")
	}
}

func TestRevertAndLateFaultProfiles(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 10, "GW-REVERT")
	markNotified(t, st, "GW-REVERT", *now)

	res, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-REVERT", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	cmdKey := res.Commands[0].CommandKey
	_, _ = eng.HandleCommandResponse(ctx, "GW-REVERT", CommandResponseRequest{CommandKey: cmdKey, Status: CommandStatusAccepted})

	// Device reboots back onto 1.0.0 -> FAILED immediately.
	bootRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-REVERT",
		FirmwareVersion: "1.0.0",
		Event:           EventBoot,
	})
	if err != nil || bootRes.NewState != store.StateFailed {
		t.Fatalf("expected FAILED on BOOT with oldVersion, got %+v err=%v", bootRes, err)
	}

	// If a late fault TRANSFER_COMPLETE arrives later, attach faultCode without changing state.
	lateRes, err := eng.HandleInform(ctx, InformRequest{
		DeviceID:        "GW-REVERT",
		FirmwareVersion: "1.0.0",
		Event:           EventTransferComplete,
		TransferComplete: &TransferCompletePayload{CommandKey: cmdKey, FaultCode: 9010, StartTime: 100, CompleteTime: 140},
	})
	if err != nil || !lateRes.LateTransferComplete || lateRes.NewState != store.StateFailed {
		t.Fatalf("expected late fault TC attached to FAILED, got %+v err=%v", lateRes, err)
	}
	dev, _ := st.GetDevice(ctx, "camp-1", "GW-REVERT")
	if dev.FaultCode == nil || *dev.FaultCode != 9010 {
		t.Fatalf("expected fault_code=9010 attached, got %+v", dev.FaultCode)
	}
}

func TestBusyRetryWithBackoffAndExhaustion(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 10, "GW-BUSY")

	// Default MaxBusyRetries = 3; first 3 BUSY rejections re-queue to PENDING, 4th fails.
	for attempt := 0; attempt < 3; attempt++ {
		markNotified(t, st, "GW-BUSY", *now)
		res, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-BUSY", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
		cr, err := eng.HandleCommandResponse(ctx, "GW-BUSY", CommandResponseRequest{
			CommandKey: res.Commands[0].CommandKey,
			Status:     CommandStatusRejected,
			Reason:     RejectReasonBusy,
		})
		if err != nil || !cr.Retried || cr.NewState != store.StatePending {
			t.Fatalf("attempt %d: expected BUSY retry to PENDING, got %+v err=%v", attempt, cr, err)
		}
	}

	// 4th BUSY rejection exhausts retries -> FAILED.
	markNotified(t, st, "GW-BUSY", *now)
	res, _ := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-BUSY", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	cr, err := eng.HandleCommandResponse(ctx, "GW-BUSY", CommandResponseRequest{
		CommandKey: res.Commands[0].CommandKey,
		Status:     CommandStatusRejected,
		Reason:     RejectReasonBusy,
	})
	if err != nil || cr.Retried || cr.NewState != store.StateFailed {
		t.Fatalf("expected FAILED after exhausting BUSY retries, got %+v err=%v", cr, err)
	}
}

func TestOpportunisticPeriodicRespectsMaxConcurrentAndPause(t *testing.T) {
	ctx := context.Background()
	st, eng, now := setupEngine(t, 1, "GW-1", "GW-2")

	// GW-1 sends PERIODIC while PENDING and campaign has 1 slot -> DOWNLOAD issued.
	r1, err := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-1", FirmwareVersion: "1.0.0", Event: EventPeriodic})
	if err != nil || len(r1.Commands) != 1 || r1.NewState != store.StateDownloadSent {
		t.Fatalf("expected opportunistic DOWNLOAD for GW-1, got %+v err=%v", r1, err)
	}

	// GW-2 sends PERIODIC while maxConcurrent=1 is full -> no command issued.
	r2, err := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-2", FirmwareVersion: "1.0.0", Event: EventPeriodic})
	if err != nil || len(r2.Commands) != 0 || r2.NewState != store.StatePending {
		t.Fatalf("expected GW-2 held in PENDING due to maxConcurrent, got %+v err=%v", r2, err)
	}

	// Pause campaign while GW-2 is NOTIFIED -> reverts to PENDING without issuing DOWNLOAD.
	markNotified(t, st, "GW-2", *now)
	_ = st.UpdateCampaignStatus(ctx, "camp-1", store.CampaignPaused, "")
	r3, err := eng.HandleInform(ctx, InformRequest{DeviceID: "GW-2", FirmwareVersion: "1.0.0", Event: EventConnectionRequest})
	if err != nil || len(r3.Commands) != 0 || r3.NewState != store.StatePending {
		t.Fatalf("expected NOTIFIED reverted to PENDING when paused, got %+v err=%v", r3, err)
	}
}
