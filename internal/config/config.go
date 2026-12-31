// Package config loads runtime tuning parameters with precedence:
// built-in defaults < config.yaml < environment overrides.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Storage   StorageConfig   `yaml:"storage"`
	Simulator SimulatorConfig `yaml:"simulator"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Timeouts  TimeoutsConfig  `yaml:"timeouts"`
	Retries   RetriesConfig   `yaml:"retries"`
}

type ServerConfig struct {
	Addr               string `yaml:"addr"`
	ReadTimeoutSec     int    `yaml:"read_timeout_sec"`
	WriteTimeoutSec    int    `yaml:"write_timeout_sec"`
	ShutdownTimeoutSec int    `yaml:"shutdown_timeout_sec"`
}

type StorageConfig struct {
	SQLitePath    string `yaml:"sqlite_path"`
	BusyTimeoutMs int    `yaml:"busy_timeout_ms"`
}

type SimulatorConfig struct {
	BaseURL        string `yaml:"base_url"`
	HTTPTimeoutSec int    `yaml:"http_timeout_sec"`
	MaxIdleConns   int    `yaml:"max_idle_conns"`
}

type SchedulerConfig struct {
	TickIntervalMs int `yaml:"tick_interval_ms"`
	NudgeWorkers   int `yaml:"nudge_workers"`
	MinSampleSize  int `yaml:"min_sample_size"`
	BusyBackoffSec int `yaml:"busy_backoff_sec"`
}

type TimeoutsConfig struct {
	NotifiedSec     int `yaml:"notified_sec"`
	DownloadSentSec int `yaml:"download_sent_sec"`
	AcceptedSec     int `yaml:"accepted_sec"`
}

type RetriesConfig struct {
	MaxNotifyRetries       int `yaml:"max_notify_retries"`
	MaxDownloadSendRetries int `yaml:"max_download_send_retries"`
	MaxBusyRetries         int `yaml:"max_busy_retries"`
}

// Default returns baseline tuning values calibrated for the 1,000-10,000 device
// simulator fleet; config.yaml overrides only the fields explicitly specified.
func Default() Config {
	return Config{
		Server: ServerConfig{
			Addr:               ":8080",
			ReadTimeoutSec:     15,
			WriteTimeoutSec:    15,
			ShutdownTimeoutSec: 10,
		},
		Storage: StorageConfig{
			SQLitePath:    "./data/controller.db",
			BusyTimeoutMs: 5000,
		},
		Simulator: SimulatorConfig{
			BaseURL:        "http://localhost:9000",
			HTTPTimeoutSec: 10,
			MaxIdleConns:   200,
		},
		Scheduler: SchedulerConfig{
			TickIntervalMs: 1000,
			NudgeWorkers:   32,
			MinSampleSize:  100,
			BusyBackoffSec: 15,
		},
		Timeouts: TimeoutsConfig{
			NotifiedSec:     20,
			DownloadSentSec: 20,
			AcceptedSec:     360,
		},
		Retries: RetriesConfig{
			MaxNotifyRetries:       2,
			MaxDownloadSendRetries: 1,
			MaxBusyRetries:         3,
		},
	}
}

// Load merges defaults, optional YAML file, and env overrides, then validates
// all invariants so misconfiguration fails fast at startup.
func Load(path string) (Config, error) {
	cfg := Default()

	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read config %q: %w", path, err)
		}
		if err := yaml.Unmarshal(raw, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config %q: %w", path, err)
		}
	}

	// Env overrides allow container and EC2 deployments to re-point storage
	// or simulator targets without editing config.yaml.
	if v := os.Getenv("SERVER_ADDR"); v != "" {
		cfg.Server.Addr = v
	}
	if v := os.Getenv("SQLITE_PATH"); v != "" {
		cfg.Storage.SQLitePath = v
	}
	if v := os.Getenv("SIMULATOR_URL"); v != "" {
		cfg.Simulator.BaseURL = v
	}

	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// Validate enforces positive timeouts/intervals and non-negative retry budgets.
func (c Config) Validate() error {
	if c.Server.Addr == "" {
		return fmt.Errorf("server.addr is required")
	}
	if c.Storage.SQLitePath == "" {
		return fmt.Errorf("storage.sqlite_path is required")
	}
	if c.Simulator.BaseURL == "" {
		return fmt.Errorf("simulator.base_url is required")
	}
	if c.Scheduler.TickIntervalMs <= 0 {
		return fmt.Errorf("scheduler.tick_interval_ms must be > 0")
	}
	if c.Scheduler.NudgeWorkers <= 0 {
		return fmt.Errorf("scheduler.nudge_workers must be > 0")
	}
	if c.Scheduler.MinSampleSize < 1 {
		return fmt.Errorf("scheduler.min_sample_size must be >= 1")
	}
	if c.Timeouts.NotifiedSec <= 0 || c.Timeouts.DownloadSentSec <= 0 || c.Timeouts.AcceptedSec <= 0 {
		return fmt.Errorf("timeouts must all be > 0")
	}
	if c.Retries.MaxNotifyRetries < 0 || c.Retries.MaxDownloadSendRetries < 0 || c.Retries.MaxBusyRetries < 0 {
		return fmt.Errorf("retry counts must be >= 0")
	}
	return nil
}

func (c Config) TickInterval() time.Duration {
	return time.Duration(c.Scheduler.TickIntervalMs) * time.Millisecond
}

func (c Config) NotifiedTimeout() time.Duration {
	return time.Duration(c.Timeouts.NotifiedSec) * time.Second
}

func (c Config) DownloadSentTimeout() time.Duration {
	return time.Duration(c.Timeouts.DownloadSentSec) * time.Second
}

func (c Config) AcceptedTimeout() time.Duration {
	return time.Duration(c.Timeouts.AcceptedSec) * time.Second
}

func (c Config) BusyBackoff() time.Duration {
	return time.Duration(c.Scheduler.BusyBackoffSec) * time.Second
}
