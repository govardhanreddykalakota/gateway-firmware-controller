package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestStoreWALAndPersistenceAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "controller.db")

	s, err := Open(ctx, dbPath, 5000)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	mode, err := s.JournalMode(ctx)
	if err != nil {
		t.Fatalf("JournalMode failed: %v", err)
	}
	if mode != "wal" {
		t.Errorf("expected journal_mode=wal, got %q", mode)
	}

	campaign := Campaign{
		ID:                      "camp-1",
		TargetVersion:           "2.0.0",
		ImageURL:                "https://cdn.example.com/fw-2.0.0.bin",
		FilterCurrentVersion:    "1.0.0",
		MaxConcurrent:           50,
		FailureThresholdPercent: 20,
		Status:                  CampaignRunning,
		CreatedAt:               time.Now().UTC(),
	}
	devices := []DeviceSeed{
		{DeviceID: "GW-001", FirmwareVersion: "1.0.0"},
		{DeviceID: "GW-002", FirmwareVersion: "1.0.0"},
		{DeviceID: "GW-003", FirmwareVersion: "1.0.0"},
	}

	if err := s.CreateCampaign(ctx, campaign, devices); err != nil {
		t.Fatalf("CreateCampaign failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen DB to simulate controller restart.
	s2, err := Open(ctx, dbPath, 5000)
	if err != nil {
		t.Fatalf("Reopen failed: %v", err)
	}
	defer s2.Close()

	got, err := s2.GetCampaign(ctx, "camp-1")
	if err != nil {
		t.Fatalf("GetCampaign after restart failed: %v", err)
	}
	if got.TargetVersion != "2.0.0" || got.Status != CampaignRunning {
		t.Errorf("unexpected campaign after restart: %+v", got)
	}

	stats, err := s2.GetCampaignStats(ctx, "camp-1")
	if err != nil {
		t.Fatalf("GetCampaignStats failed: %v", err)
	}
	if stats.Total != 3 || stats.Counts[StatePending] != 3 {
		t.Errorf("expected 3 pending devices, got %+v", stats)
	}

	if err := s2.UpdateCampaignStatus(ctx, "camp-1", CampaignPaused, ""); err != nil {
		t.Fatalf("UpdateCampaignStatus failed: %v", err)
	}
	paused, err := s2.ListCampaignsByStatus(ctx, CampaignPaused)
	if err != nil || len(paused) != 1 || paused[0].ID != "camp-1" {
		t.Fatalf("expected 1 paused campaign, got %+v (err=%v)", paused, err)
	}
}
