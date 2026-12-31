package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFromYAMLAndEnvOverride(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	content := `
server:
  addr: ":9090"
storage:
  sqlite_path: "/tmp/test.db"
simulator:
  base_url: "http://sim.local:9000"
scheduler:
  tick_interval_ms: 500
  nudge_workers: 16
  min_sample_size: 10
timeouts:
  notified_sec: 15
  download_sent_sec: 15
  accepted_sec: 300
retries:
  max_notify_retries: 3
`
	if err := os.WriteFile(cfgPath, []byte(content), 0o644); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	t.Setenv("SIMULATOR_URL", "http://override:9001")

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Server.Addr != ":9090" {
		t.Errorf("expected addr :9090, got %s", cfg.Server.Addr)
	}
	if cfg.Simulator.BaseURL != "http://override:9001" {
		t.Errorf("expected env override simulator url, got %s", cfg.Simulator.BaseURL)
	}
	if cfg.Retries.MaxNotifyRetries != 3 {
		t.Errorf("expected max_notify_retries=3, got %d", cfg.Retries.MaxNotifyRetries)
	}
	// Unspecified fields should retain defaults.
	if cfg.Retries.MaxDownloadSendRetries != 1 {
		t.Errorf("expected default max_download_send_retries=1, got %d", cfg.Retries.MaxDownloadSendRetries)
	}
}

func TestValidateRejectsInvalid(t *testing.T) {
	cfg := Default()
	cfg.Timeouts.AcceptedSec = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error for accepted_sec=0")
	}
}
