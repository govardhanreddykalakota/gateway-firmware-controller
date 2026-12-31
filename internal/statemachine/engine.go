package statemachine

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/store"
)

// Engine executes atomic device state transitions against the SQLite store.
// Every event handler runs in a single transaction so duplicate or concurrent
// callbacks for the same gateway never double-issue DOWNLOAD commands.
type Engine struct {
	store *store.Store
	cfg   config.Config
	now   func() time.Time
}

func NewEngine(st *store.Store, cfg config.Config) *Engine {
	return &Engine{
		store: st,
		cfg:   cfg,
		now:   func() time.Time { return time.Now().UTC() },
	}
}

// WithClock overrides the wall clock for deterministic unit tests.
func (e *Engine) WithClock(fn func() time.Time) *Engine {
	e.now = fn
	return e
}

// HandleInform processes POST /devices/{deviceId}/inform and returns zero or
// one DOWNLOAD command to execute during the current device session.
func (e *Engine) HandleInform(ctx context.Context, req InformRequest) (InformResult, error) {
	result := InformResult{Commands: []Command{}}

	tx, err := e.store.DB().BeginTx(ctx, nil)
	if err != nil {
		return result, fmt.Errorf("begin inform tx: %w", err)
	}
	defer tx.Rollback()

	now := e.now()

	if req.Event == EventTransferComplete && req.TransferComplete != nil && req.TransferComplete.CommandKey != "" {
		res, err := e.handleTransferCompleteTx(ctx, tx, req, now)
		if err != nil {
			return result, err
		}
		if err := tx.Commit(); err != nil {
			return result, fmt.Errorf("commit transfer complete tx: %w", err)
		}
		return res, nil
	}

	res, err := e.handleSessionInformTx(ctx, tx, req, now)
	if err != nil {
		return result, err
	}
	if err := tx.Commit(); err != nil {
		return result, fmt.Errorf("commit session inform tx: %w", err)
	}
	return res, nil
}

// HandleCommandResponse processes POST /devices/{deviceId}/command-response.
// Correlation is strictly by commandKey; duplicate or out-of-order responses
// are ignored idempotently.
func (e *Engine) HandleCommandResponse(ctx context.Context, deviceID string, req CommandResponseRequest) (CommandResponseResult, error) {
	var result CommandResponseResult

	tx, err := e.store.DB().BeginTx(ctx, nil)
	if err != nil {
		return result, fmt.Errorf("begin command-response tx: %w", err)
	}
	defer tx.Rollback()

	now := e.now()
	rec, err := loadByCommandKeyTx(ctx, tx, req.CommandKey)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && rec.DeviceID != deviceID) {
		result.Duplicate = true
		return result, nil
	}
	if err != nil {
		return result, err
	}

	result.CampaignID = rec.CampaignID
	result.PreviousState = rec.State
	result.NewState = rec.State

	// Only DOWNLOAD_SENT awaits command-response; any other state indicates a
	// duplicate or stale callback after a retry/timeout.
	if rec.State != store.StateDownloadSent {
		result.Duplicate = true
		return result, nil
	}

	switch req.Status {
	case CommandStatusAccepted:
		deadline := now.Add(e.cfg.AcceptedTimeout()).UnixMilli()
		_, err = tx.ExecContext(ctx, `
			UPDATE campaign_devices
			SET state = ?, state_deadline = ?, last_reason = ?, updated_at = ?
			WHERE campaign_id = ? AND device_id = ?
		`, string(store.StateAccepted), deadline, "COMMAND_ACCEPTED", now.UnixMilli(), rec.CampaignID, rec.DeviceID)
		if err != nil {
			return result, fmt.Errorf("transition to ACCEPTED: %w", err)
		}
		result.NewState = store.StateAccepted

	case CommandStatusRejected:
		if req.Reason == RejectReasonBusy && rec.BusyRetries < e.cfg.Retries.MaxBusyRetries {
			// BUSY is transient; clear command_key and re-queue with backoff.
			nextEligible := now.Add(e.cfg.BusyBackoff()).UnixMilli()
			_, err = tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, command_key = NULL, state_deadline = NULL,
				    busy_retries = busy_retries + 1, next_eligible_at = ?,
				    last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StatePending), nextEligible, "REJECTED_BUSY_RETRY", now.UnixMilli(), rec.CampaignID, rec.DeviceID)
			if err != nil {
				return result, fmt.Errorf("requeue BUSY device: %w", err)
			}
			result.NewState = store.StatePending
			result.Retried = true
		} else {
			reason := "REJECTED"
			if req.Reason != "" {
				reason = "REJECTED_" + strings.ToUpper(req.Reason)
			}
			_, err = tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateFailed), reason, now.UnixMilli(), rec.CampaignID, rec.DeviceID)
			if err != nil {
				return result, fmt.Errorf("transition to FAILED on reject: %w", err)
			}
			result.NewState = store.StateFailed
		}

	default:
		return result, fmt.Errorf("unsupported command-response status %q", req.Status)
	}

	if err := tx.Commit(); err != nil {
		return result, fmt.Errorf("commit command-response tx: %w", err)
	}
	return result, nil
}

func (e *Engine) handleTransferCompleteTx(ctx context.Context, tx *sql.Tx, req InformRequest, now time.Time) (InformResult, error) {
	result := InformResult{Commands: []Command{}}
	tc := req.TransferComplete

	rec, err := loadByCommandKeyTx(ctx, tx, tc.CommandKey)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && rec.DeviceID != req.DeviceID) {
		result.Duplicate = true
		return result, nil
	}
	if err != nil {
		return result, err
	}

	result.CampaignID = rec.CampaignID
	result.PreviousState = rec.State
	result.NewState = rec.State

	// Terminal states are immutable so late callbacks never perturb circuit-breaker
	// accounting; we still attach the TransferComplete evidence once for auditability.
	if rec.State.IsTerminal() {
		if rec.TransferCompleteReceived {
			result.Duplicate = true
			return result, nil
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE campaign_devices
			SET current_version = ?, transfer_complete_received = 1,
			    fault_code = ?, download_start_time = ?, download_complete_time = ?,
			    updated_at = ?
			WHERE campaign_id = ? AND device_id = ?
		`, req.FirmwareVersion, tc.FaultCode, tc.StartTime, tc.CompleteTime, now.UnixMilli(), rec.CampaignID, rec.DeviceID)
		if err != nil {
			return result, fmt.Errorf("record late transfer complete: %w", err)
		}
		result.LateTransferComplete = true
		return result, nil
	}

	// Accept TRANSFER_COMPLETE from ACCEPTED (or DOWNLOAD_SENT if ACCEPTED raced).
	newState := store.StateSucceeded
	reason := "TRANSFER_COMPLETE_OK"
	if tc.FaultCode != 0 {
		newState = store.StateFailed
		reason = fmt.Sprintf("TRANSFER_FAULT_%d", tc.FaultCode)
	}

	_, err = tx.ExecContext(ctx, `
		UPDATE campaign_devices
		SET state = ?, current_version = ?, state_deadline = NULL,
		    transfer_complete_received = 1, fault_code = ?,
		    download_start_time = ?, download_complete_time = ?,
		    last_reason = ?, updated_at = ?
		WHERE campaign_id = ? AND device_id = ?
	`, string(newState), req.FirmwareVersion, tc.FaultCode,
		tc.StartTime, tc.CompleteTime, reason, now.UnixMilli(),
		rec.CampaignID, rec.DeviceID)
	if err != nil {
		return result, fmt.Errorf("apply transfer complete: %w", err)
	}
	result.NewState = newState
	return result, nil
}

func (e *Engine) handleSessionInformTx(ctx context.Context, tx *sql.Tx, req InformRequest, now time.Time) (InformResult, error) {
	result := InformResult{Commands: []Command{}}

	rec, err := loadActiveDeviceCampaignTx(ctx, tx, req.DeviceID)
	if errors.Is(err, sql.ErrNoRows) {
		return result, nil
	}
	if err != nil {
		return result, err
	}

	result.CampaignID = rec.CampaignID
	result.PreviousState = rec.State
	result.NewState = rec.State

	// Always refresh the latest reported firmware version.
	if _, err := tx.ExecContext(ctx, `
		UPDATE campaign_devices SET current_version = ?, updated_at = ?
		WHERE campaign_id = ? AND device_id = ?
	`, req.FirmwareVersion, now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
		return result, fmt.Errorf("update current_version: %w", err)
	}

	switch rec.State {
	case store.StateAccepted:
		// Use firmwareVersion as evidence when a gateway reboots without sending
		// TRANSFER_COMPLETE (covers no_tc, revert, and early BOOT before late TC).
		if req.FirmwareVersion == rec.TargetVersion {
			reason := "VERSION_CONFIRMED_ON_" + req.Event
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateSucceeded), reason, now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("confirm upgrade on %s: %w", req.Event, err)
			}
			result.NewState = store.StateSucceeded
			return result, nil
		}
		if req.Event == EventBoot {
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateFailed), "REVERTED_TO_OLD_VERSION", now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("mark reverted on BOOT: %w", err)
			}
			result.NewState = store.StateFailed
			return result, nil
		}
		result.Duplicate = true
		return result, nil

	case store.StateNotified:
		if req.FirmwareVersion == rec.TargetVersion {
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateSucceeded), "ALREADY_ON_TARGET_VERSION", now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("mark already upgraded: %w", err)
			}
			result.NewState = store.StateSucceeded
			return result, nil
		}
		if rec.CampaignStatus != store.CampaignRunning {
			// Campaign paused/halted while nudge was in flight; release concurrency slot.
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StatePending), "CAMPAIGN_NOT_RUNNING", now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("revert notified device to pending: %w", err)
			}
			result.NewState = store.StatePending
			return result, nil
		}
		cmd, err := e.issueDownloadTx(ctx, tx, rec, now)
		if err != nil {
			return result, err
		}
		result.Commands = []Command{cmd}
		result.NewState = store.StateDownloadSent
		return result, nil

	case store.StatePending:
		if req.FirmwareVersion == rec.TargetVersion {
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateSucceeded), "ALREADY_ON_TARGET_VERSION", now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("mark pending already upgraded: %w", err)
			}
			result.NewState = store.StateSucceeded
			return result, nil
		}
		// Opportunistically piggyback DOWNLOAD onto an incoming PERIODIC/BOOT session
		// if the campaign is RUNNING, backoff has elapsed, and concurrency allows.
		if rec.CampaignStatus == store.CampaignRunning && now.UnixMilli() >= rec.NextEligibleAt {
			inFlight, err := countInFlightTx(ctx, tx, rec.CampaignID)
			if err != nil {
				return result, err
			}
			if inFlight < rec.MaxConcurrent {
				cmd, err := e.issueDownloadTx(ctx, tx, rec, now)
				if err != nil {
					return result, err
				}
				result.Commands = []Command{cmd}
				result.NewState = store.StateDownloadSent
				return result, nil
			}
		}
		return result, nil

	case store.StateDownloadSent:
		if req.FirmwareVersion == rec.TargetVersion {
			if _, err := tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = ?, state_deadline = NULL, last_reason = ?, updated_at = ?
				WHERE campaign_id = ? AND device_id = ?
			`, string(store.StateSucceeded), "ALREADY_ON_TARGET_VERSION", now.UnixMilli(), rec.CampaignID, rec.DeviceID); err != nil {
				return result, fmt.Errorf("mark download_sent upgraded: %w", err)
			}
			result.NewState = store.StateSucceeded
			return result, nil
		}
		// Duplicate inform while waiting for /command-response; do not re-issue DOWNLOAD.
		result.Duplicate = true
		return result, nil

	default:
		// Terminal states (SUCCEEDED, FAILED, TIMED_OUT): no commands issued.
		return result, nil
	}
}

func (e *Engine) issueDownloadTx(ctx context.Context, tx *sql.Tx, rec deviceCampaignRecord, now time.Time) (Command, error) {
	key, err := generateCommandKey()
	if err != nil {
		return Command{}, err
	}
	deadline := now.Add(e.cfg.DownloadSentTimeout()).UnixMilli()
	_, err = tx.ExecContext(ctx, `
		UPDATE campaign_devices
		SET state = ?, command_key = ?, state_deadline = ?, last_reason = ?, updated_at = ?
		WHERE campaign_id = ? AND device_id = ?
	`, string(store.StateDownloadSent), key, deadline, "DOWNLOAD_ISSUED", now.UnixMilli(), rec.CampaignID, rec.DeviceID)
	if err != nil {
		return Command{}, fmt.Errorf("issue download: %w", err)
	}
	return Command{
		Type:          CommandTypeDownload,
		CommandKey:    key,
		URL:           rec.ImageURL,
		TargetVersion: rec.TargetVersion,
	}, nil
}

type deviceCampaignRecord struct {
	CampaignID               string
	DeviceID                 string
	State                    store.DeviceState
	BusyRetries              int
	NextEligibleAt           int64
	TransferCompleteReceived bool
	TargetVersion            string
	ImageURL                 string
	MaxConcurrent            int
	CampaignStatus           store.CampaignStatus
}

func loadByCommandKeyTx(ctx context.Context, tx *sql.Tx, commandKey string) (deviceCampaignRecord, error) {
	var rec deviceCampaignRecord
	var stateStr, statusStr string
	var tcReceived int

	err := tx.QueryRowContext(ctx, `
		SELECT cd.campaign_id, cd.device_id, cd.state, cd.busy_retries,
		       cd.next_eligible_at, cd.transfer_complete_received,
		       c.target_version, c.image_url, c.max_concurrent, c.status
		FROM campaign_devices cd
		JOIN campaigns c ON c.id = cd.campaign_id
		WHERE cd.command_key = ?
	`, commandKey).Scan(
		&rec.CampaignID, &rec.DeviceID, &stateStr, &rec.BusyRetries,
		&rec.NextEligibleAt, &tcReceived,
		&rec.TargetVersion, &rec.ImageURL, &rec.MaxConcurrent, &statusStr,
	)
	if err != nil {
		return rec, err
	}
	rec.State = store.DeviceState(stateStr)
	rec.CampaignStatus = store.CampaignStatus(statusStr)
	rec.TransferCompleteReceived = tcReceived == 1
	return rec, nil
}

// loadActiveDeviceCampaignTx prefers a non-terminal device row (ordered by newest
// campaign) so re-targeted devices correlate with their active campaign first.
func loadActiveDeviceCampaignTx(ctx context.Context, tx *sql.Tx, deviceID string) (deviceCampaignRecord, error) {
	var rec deviceCampaignRecord
	var stateStr, statusStr string
	var tcReceived int

	err := tx.QueryRowContext(ctx, `
		SELECT cd.campaign_id, cd.device_id, cd.state, cd.busy_retries,
		       cd.next_eligible_at, cd.transfer_complete_received,
		       c.target_version, c.image_url, c.max_concurrent, c.status
		FROM campaign_devices cd
		JOIN campaigns c ON c.id = cd.campaign_id
		WHERE cd.device_id = ?
		ORDER BY
			CASE WHEN cd.state NOT IN ('SUCCEEDED', 'FAILED', 'TIMED_OUT') THEN 0 ELSE 1 END,
			c.created_at DESC
		LIMIT 1
	`, deviceID).Scan(
		&rec.CampaignID, &rec.DeviceID, &stateStr, &rec.BusyRetries,
		&rec.NextEligibleAt, &tcReceived,
		&rec.TargetVersion, &rec.ImageURL, &rec.MaxConcurrent, &statusStr,
	)
	if err != nil {
		return rec, err
	}
	rec.State = store.DeviceState(stateStr)
	rec.CampaignStatus = store.CampaignStatus(statusStr)
	rec.TransferCompleteReceived = tcReceived == 1
	return rec, nil
}

func countInFlightTx(ctx context.Context, tx *sql.Tx, campaignID string) (int, error) {
	var count int
	err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM campaign_devices
		WHERE campaign_id = ? AND state IN ('NOTIFIED', 'DOWNLOAD_SENT', 'ACCEPTED')
	`, campaignID).Scan(&count)
	return count, err
}

func generateCommandKey() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate command key: %w", err)
	}
	return "cmd-" + hex.EncodeToString(b[:]), nil
}
