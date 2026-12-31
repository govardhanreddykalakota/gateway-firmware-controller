package store

import (
	"context"
	"fmt"
	"time"

	"gateway-firmware-controller/internal/config"
)

// SweepResult summarizes retries and terminal timeouts applied in a single sweep.
type SweepResult struct {
	Retries  map[DeviceState]int
	Timeouts map[DeviceState]int
}

// ClaimPendingDevices atomically transitions eligible PENDING devices to NOTIFIED
// while enforcing the campaign's maxConcurrent cap inside the transaction.
// Claiming before sending the HTTP nudge eliminates the race where a gateway
// responds with /inform before the 202 response returns to the dispatcher.
func (s *Store) ClaimPendingDevices(
	ctx context.Context,
	campaignID string,
	maxConcurrent int,
	now time.Time,
	notifiedDeadline time.Time,
) ([]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer tx.Rollback()

	var inFlight int
	if err := tx.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM campaign_devices
		WHERE campaign_id = ? AND state IN ('NOTIFIED', 'DOWNLOAD_SENT', 'ACCEPTED')
	`, campaignID).Scan(&inFlight); err != nil {
		return nil, fmt.Errorf("count in-flight: %w", err)
	}

	available := maxConcurrent - inFlight
	if available <= 0 {
		return nil, nil
	}

	nowMs := now.UnixMilli()
	rows, err := tx.QueryContext(ctx, `
		SELECT device_id FROM campaign_devices
		WHERE campaign_id = ? AND state = 'PENDING' AND next_eligible_at <= ?
		ORDER BY updated_at ASC, device_id ASC
		LIMIT ?
	`, campaignID, nowMs, available)
	if err != nil {
		return nil, fmt.Errorf("select pending devices: %w", err)
	}

	var deviceIDs []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("scan pending device: %w", err)
		}
		deviceIDs = append(deviceIDs, id)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(deviceIDs) == 0 {
		return nil, nil
	}

	deadlineMs := notifiedDeadline.UnixMilli()
	stmt, err := tx.PrepareContext(ctx, `
		UPDATE campaign_devices
		SET state = 'NOTIFIED', state_deadline = ?, last_reason = 'NUDGE_DISPATCHED', updated_at = ?
		WHERE campaign_id = ? AND device_id = ? AND state = 'PENDING'
	`)
	if err != nil {
		return nil, fmt.Errorf("prepare claim update: %w", err)
	}
	defer stmt.Close()

	for _, id := range deviceIDs {
		if _, err := stmt.ExecContext(ctx, deadlineMs, nowMs, campaignID, id); err != nil {
			return nil, fmt.Errorf("claim device %s: %w", id, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit claim tx: %w", err)
	}
	return deviceIDs, nil
}

// RevertNotifiedToPending releases a concurrency slot when an outbound nudge fails
// transiently (network/5xx). Guarded by state='NOTIFIED' so an already-woken
// device is never rolled back.
func (s *Store) RevertNotifiedToPending(ctx context.Context, campaignID, deviceID string, now time.Time, reason string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE campaign_devices
		SET state = 'PENDING', state_deadline = NULL, last_reason = ?, updated_at = ?
		WHERE campaign_id = ? AND device_id = ? AND state = 'NOTIFIED'
	`, reason, now.UnixMilli(), campaignID, deviceID)
	return err
}

// FailNotifiedDevice marks a NOTIFIED device FAILED on permanent nudge errors (e.g., 404).
func (s *Store) FailNotifiedDevice(ctx context.Context, campaignID, deviceID string, now time.Time, reason string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE campaign_devices
		SET state = 'FAILED', state_deadline = NULL, last_reason = ?, updated_at = ?
		WHERE campaign_id = ? AND device_id = ? AND state = 'NOTIFIED'
	`, reason, now.UnixMilli(), campaignID, deviceID)
	return err
}

// SweepExpiredDeadlines transitions waiting devices whose state_deadline has passed.
// Safe-to-retry states (NOTIFIED, DOWNLOAD_SENT) re-queue to PENDING up to their
// configured retry caps; ACCEPTED is never retried and goes straight to TIMED_OUT.
func (s *Store) SweepExpiredDeadlines(ctx context.Context, now time.Time, cfg config.Config) (SweepResult, error) {
	res := SweepResult{
		Retries:  make(map[DeviceState]int),
		Timeouts: make(map[DeviceState]int),
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return res, fmt.Errorf("begin sweep tx: %w", err)
	}
	defer tx.Rollback()

	nowMs := now.UnixMilli()
	rows, err := tx.QueryContext(ctx, `
		SELECT campaign_id, device_id, state, notify_retries, download_send_retries
		FROM campaign_devices
		WHERE state_deadline IS NOT NULL AND state_deadline <= ?
	`, nowMs)
	if err != nil {
		return res, fmt.Errorf("query expired deadlines: %w", err)
	}

	type expiredRow struct {
		campaignID          string
		deviceID            string
		state               DeviceState
		notifyRetries       int
		downloadSendRetries int
	}
	var expired []expiredRow
	for rows.Next() {
		var r expiredRow
		var st string
		if err := rows.Scan(&r.campaignID, &r.deviceID, &st, &r.notifyRetries, &r.downloadSendRetries); err != nil {
			_ = rows.Close()
			return res, fmt.Errorf("scan expired row: %w", err)
		}
		r.state = DeviceState(st)
		expired = append(expired, r)
	}
	if err := rows.Close(); err != nil {
		return res, err
	}
	if err := rows.Err(); err != nil {
		return res, err
	}
	if len(expired) == 0 {
		return res, nil
	}

	for _, r := range expired {
		switch r.state {
		case StateNotified:
			if r.notifyRetries < cfg.Retries.MaxNotifyRetries {
				_, err = tx.ExecContext(ctx, `
					UPDATE campaign_devices
					SET state = 'PENDING', state_deadline = NULL,
					    notify_retries = notify_retries + 1,
					    last_reason = 'NOTIFIED_TIMEOUT_RETRY', updated_at = ?
					WHERE campaign_id = ? AND device_id = ? AND state = 'NOTIFIED'
				`, nowMs, r.campaignID, r.deviceID)
				if err != nil {
					return res, fmt.Errorf("retry notified %s: %w", r.deviceID, err)
				}
				res.Retries[StateNotified]++
			} else {
				_, err = tx.ExecContext(ctx, `
					UPDATE campaign_devices
					SET state = 'TIMED_OUT', state_deadline = NULL,
					    last_reason = 'NOTIFIED_TIMEOUT', updated_at = ?
					WHERE campaign_id = ? AND device_id = ? AND state = 'NOTIFIED'
				`, nowMs, r.campaignID, r.deviceID)
				if err != nil {
					return res, fmt.Errorf("timeout notified %s: %w", r.deviceID, err)
				}
				res.Timeouts[StateNotified]++
			}

		case StateDownloadSent:
			if r.downloadSendRetries < cfg.Retries.MaxDownloadSendRetries {
				// Clear command_key so the next DOWNLOAD session gets a fresh key.
				_, err = tx.ExecContext(ctx, `
					UPDATE campaign_devices
					SET state = 'PENDING', command_key = NULL, state_deadline = NULL,
					    download_send_retries = download_send_retries + 1,
					    last_reason = 'DOWNLOAD_SENT_TIMEOUT_RETRY', updated_at = ?
					WHERE campaign_id = ? AND device_id = ? AND state = 'DOWNLOAD_SENT'
				`, nowMs, r.campaignID, r.deviceID)
				if err != nil {
					return res, fmt.Errorf("retry download_sent %s: %w", r.deviceID, err)
				}
				res.Retries[StateDownloadSent]++
			} else {
				_, err = tx.ExecContext(ctx, `
					UPDATE campaign_devices
					SET state = 'TIMED_OUT', state_deadline = NULL,
					    last_reason = 'DOWNLOAD_SENT_TIMEOUT', updated_at = ?
					WHERE campaign_id = ? AND device_id = ? AND state = 'DOWNLOAD_SENT'
				`, nowMs, r.campaignID, r.deviceID)
				if err != nil {
					return res, fmt.Errorf("timeout download_sent %s: %w", r.deviceID, err)
				}
				res.Timeouts[StateDownloadSent]++
			}

		case StateAccepted:
			// ACCEPTED is never retried: re-sending DOWNLOAD mid-flash/reboot is unsafe.
			_, err = tx.ExecContext(ctx, `
				UPDATE campaign_devices
				SET state = 'TIMED_OUT', state_deadline = NULL,
				    last_reason = 'ACCEPTED_TIMEOUT', updated_at = ?
				WHERE campaign_id = ? AND device_id = ? AND state = 'ACCEPTED'
			`, nowMs, r.campaignID, r.deviceID)
			if err != nil {
				return res, fmt.Errorf("timeout accepted %s: %w", r.deviceID, err)
			}
			res.Timeouts[StateAccepted]++
		}
	}

	if err := tx.Commit(); err != nil {
		return res, fmt.Errorf("commit sweep tx: %w", err)
	}
	return res, nil
}
