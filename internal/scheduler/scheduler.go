// Package scheduler runs the background campaign control loop: sweeping expired
// state deadlines, enforcing the circuit breaker, completing finished campaigns,
// and dispatching connection-request nudges up to maxConcurrent.
package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"gateway-firmware-controller/internal/client"
	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/store"
)

// Observer receives scheduler lifecycle updates for Prometheus metrics.
type Observer interface {
	OnSweep(res store.SweepResult)
	OnCampaignStats(campaignID string, stats store.CampaignStats)
}

type Scheduler struct {
	store    *store.Store
	client   client.SimulatorClient
	cfg      config.Config
	logger   *slog.Logger
	observer Observer
	now      func() time.Time
}

func New(st *store.Store, sim client.SimulatorClient, cfg config.Config, logger *slog.Logger, obs Observer) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		store:    st,
		client:   sim,
		cfg:      cfg,
		logger:   logger,
		observer: obs,
		now:      func() time.Time { return time.Now().UTC() },
	}
}

// WithClock overrides the wall clock for deterministic unit tests.
func (s *Scheduler) WithClock(fn func() time.Time) *Scheduler {
	s.now = fn
	return s
}

// Run executes an immediate recovery tick on startup and then ticks on
// cfg.TickInterval() until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) {
	if err := s.Tick(ctx); err != nil && ctx.Err() == nil {
		s.logger.Error("initial scheduler tick failed", "err", err)
	}

	ticker := time.NewTicker(s.cfg.TickInterval())
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.Tick(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error("scheduler tick failed", "err", err)
			}
		}
	}
}

// Tick performs one deterministic pass of timeout sweeping, circuit-breaker /
// completion checks, and bounded nudge dispatch across all RUNNING campaigns.
func (s *Scheduler) Tick(ctx context.Context) error {
	now := s.now()

	// Sweep expired deadlines across all campaigns (including PAUSED/HALTED)
	// so already in-flight devices still resolve cleanly.
	sweepRes, err := s.store.SweepExpiredDeadlines(ctx, now, s.cfg)
	if err != nil {
		return fmt.Errorf("sweep expired deadlines: %w", err)
	}
	if s.observer != nil {
		s.observer.OnSweep(sweepRes)
	}

	// Refresh gauges for all non-completed campaigns; only RUNNING ones dispatch new work.
	campaigns, err := s.store.ListCampaignsByStatus(ctx, store.CampaignRunning, store.CampaignPaused, store.CampaignHalted)
	if err != nil {
		return fmt.Errorf("list active campaigns: %w", err)
	}

	for _, c := range campaigns {
		stats, err := s.store.GetCampaignStats(ctx, c.ID)
		if err != nil {
			s.logger.Error("failed to read campaign stats", "campaign_id", c.ID, "err", err)
			continue
		}
		if s.observer != nil {
			s.observer.OnCampaignStats(c.ID, stats)
		}

		if c.Status != store.CampaignRunning {
			continue
		}

		// Mark campaign completed once every target device reaches a terminal state.
		if stats.Total == stats.Terminal {
			if err := s.store.UpdateCampaignStatus(ctx, c.ID, store.CampaignCompleted, ""); err != nil {
				s.logger.Error("failed to mark campaign completed", "campaign_id", c.ID, "err", err)
				continue
			}
			s.logger.Info("campaign completed",
				"campaign_id", c.ID,
				"total", stats.Total,
				"succeeded", stats.Counts[store.StateSucceeded],
				"failed", stats.Counts[store.StateFailed],
				"timed_out", stats.Counts[store.StateTimedOut],
				"failure_rate_percent", stats.FailureRate,
			)
			continue
		}

		// Trip circuit breaker if terminal failure rate breaches threshold after minSampleSize.
		if stats.Terminal >= s.cfg.Scheduler.MinSampleSize && stats.FailureRate > c.FailureThresholdPercent {
			reason := fmt.Sprintf(
				"failure rate %.2f%% exceeded threshold %.2f%% (sample=%d)",
				stats.FailureRate, c.FailureThresholdPercent, stats.Terminal,
			)
			if err := s.store.UpdateCampaignStatus(ctx, c.ID, store.CampaignHalted, reason); err != nil {
				s.logger.Error("failed to halt campaign", "campaign_id", c.ID, "err", err)
				continue
			}
			s.logger.Warn("campaign auto-halted by circuit breaker",
				"campaign_id", c.ID,
				"reason", reason,
			)
			continue
		}

		// Fill spare concurrency slots with eligible PENDING devices.
		if stats.Counts[store.StatePending] > 0 && stats.InFlight < c.MaxConcurrent {
			deadline := now.Add(s.cfg.NotifiedTimeout())
			claimed, err := s.store.ClaimPendingDevices(ctx, c.ID, c.MaxConcurrent, now, deadline)
			if err != nil {
				s.logger.Error("failed to claim pending devices", "campaign_id", c.ID, "err", err)
				continue
			}
			if len(claimed) > 0 {
				s.dispatchNudges(ctx, c.ID, claimed)
			}
		}
	}

	return nil
}

// dispatchNudges fans out outbound connection-request HTTP calls across a
// bounded worker pool so a high maxConcurrent never spawns unbounded goroutines.
func (s *Scheduler) dispatchNudges(ctx context.Context, campaignID string, deviceIDs []string) {
	workers := s.cfg.Scheduler.NudgeWorkers
	if workers > len(deviceIDs) {
		workers = len(deviceIDs)
	}

	jobs := make(chan string, len(deviceIDs))
	for _, id := range deviceIDs {
		jobs <- id
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for deviceID := range jobs {
				if ctx.Err() != nil {
					return
				}
				status, err := s.client.SendConnectionRequest(ctx, deviceID)
				if err == nil {
					continue
				}
				now := s.now()
				if status == http.StatusNotFound {
					if ferr := s.store.FailNotifiedDevice(ctx, campaignID, deviceID, now, "DEVICE_NOT_FOUND"); ferr != nil {
						s.logger.Error("failed to mark 404 device failed", "device_id", deviceID, "err", ferr)
					}
					continue
				}
				// Transient network/5xx error: release slot so next tick retries cleanly.
				if rerr := s.store.RevertNotifiedToPending(ctx, campaignID, deviceID, now, "NUDGE_SEND_FAILED"); rerr != nil {
					s.logger.Error("failed to revert notified device", "device_id", deviceID, "err", rerr)
				}
			}
		}()
	}
	wg.Wait()
}
