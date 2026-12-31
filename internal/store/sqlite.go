package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

var (
	ErrNotFound = errors.New("record not found")
)

type Store struct {
	db *sql.DB
}

func Open(ctx context.Context, path string, busyTimeoutMs int) (*Store, error) {
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("create db directory: %w", err)
		}
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	// Single writer connection prevents SQLITE_BUSY under concurrent goroutines
	// while WAL mode keeps transactions fast and crash-safe.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	pragmas := []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA synchronous=NORMAL;",
		"PRAGMA foreign_keys=ON;",
		fmt.Sprintf("PRAGMA busy_timeout=%d;", busyTimeoutMs),
	}
	for _, p := range pragmas {
		if _, err := db.ExecContext(ctx, p); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply pragma %q: %w", p, err)
		}
	}

	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) DB() *sql.DB {
	return s.db
}

func (s *Store) migrate(ctx context.Context) error {
	const schema = `
CREATE TABLE IF NOT EXISTS campaigns (
	id                        TEXT PRIMARY KEY,
	target_version            TEXT NOT NULL,
	image_url                 TEXT NOT NULL,
	filter_current_version    TEXT NOT NULL,
	max_concurrent            INTEGER NOT NULL,
	failure_threshold_percent REAL NOT NULL,
	status                    TEXT NOT NULL,
	halt_reason               TEXT NOT NULL DEFAULT '',
	created_at                INTEGER NOT NULL,
	updated_at                INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS campaign_devices (
	campaign_id                TEXT NOT NULL,
	device_id                  TEXT NOT NULL,
	initial_version            TEXT NOT NULL,
	current_version            TEXT NOT NULL,
	state                      TEXT NOT NULL,
	command_key                TEXT,
	notify_retries             INTEGER NOT NULL DEFAULT 0,
	download_send_retries      INTEGER NOT NULL DEFAULT 0,
	busy_retries               INTEGER NOT NULL DEFAULT 0,
	state_deadline             INTEGER,
	next_eligible_at           INTEGER NOT NULL DEFAULT 0,
	fault_code                 INTEGER,
	last_reason                TEXT NOT NULL DEFAULT '',
	transfer_complete_received INTEGER NOT NULL DEFAULT 0,
	download_start_time        REAL,
	download_complete_time     REAL,
	updated_at                 INTEGER NOT NULL,
	PRIMARY KEY (campaign_id, device_id),
	FOREIGN KEY (campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_campaign_devices_command_key
	ON campaign_devices(command_key)
	WHERE command_key IS NOT NULL AND command_key != '';

CREATE INDEX IF NOT EXISTS idx_campaign_devices_device_id
	ON campaign_devices(device_id);

CREATE INDEX IF NOT EXISTS idx_campaign_devices_campaign_state
	ON campaign_devices(campaign_id, state);

CREATE INDEX IF NOT EXISTS idx_campaign_devices_deadline
	ON campaign_devices(state_deadline)
	WHERE state_deadline IS NOT NULL;
`
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("run schema migrations: %w", err)
	}
	return nil
}

func (s *Store) JournalMode(ctx context.Context) (string, error) {
	var mode string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&mode); err != nil {
		return "", err
	}
	return mode, nil
}

func (s *Store) CreateCampaign(ctx context.Context, c Campaign, devices []DeviceSeed) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	nowMs := c.CreatedAt.UnixMilli()
	if nowMs == 0 {
		nowMs = time.Now().UnixMilli()
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO campaigns (
			id, target_version, image_url, filter_current_version,
			max_concurrent, failure_threshold_percent, status, halt_reason,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, c.ID, c.TargetVersion, c.ImageURL, c.FilterCurrentVersion,
		c.MaxConcurrent, c.FailureThresholdPercent, string(c.Status), c.HaltReason,
		nowMs, nowMs)
	if err != nil {
		return fmt.Errorf("insert campaign: %w", err)
	}

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO campaign_devices (
			campaign_id, device_id, initial_version, current_version,
			state, next_eligible_at, updated_at
		) VALUES (?, ?, ?, ?, ?, 0, ?)
	`)
	if err != nil {
		return fmt.Errorf("prepare device insert: %w", err)
	}
	defer stmt.Close()

	for _, d := range devices {
		if _, err := stmt.ExecContext(ctx, c.ID, d.DeviceID, d.FirmwareVersion, d.FirmwareVersion, string(StatePending), nowMs); err != nil {
			return fmt.Errorf("insert device %s: %w", d.DeviceID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit campaign: %w", err)
	}
	return nil
}

func (s *Store) GetCampaign(ctx context.Context, id string) (Campaign, error) {
	var c Campaign
	var status string
	var createdMs, updatedMs int64

	err := s.db.QueryRowContext(ctx, `
		SELECT id, target_version, image_url, filter_current_version,
		       max_concurrent, failure_threshold_percent, status, halt_reason,
		       created_at, updated_at
		FROM campaigns WHERE id = ?
	`, id).Scan(
		&c.ID, &c.TargetVersion, &c.ImageURL, &c.FilterCurrentVersion,
		&c.MaxConcurrent, &c.FailureThresholdPercent, &status, &c.HaltReason,
		&createdMs, &updatedMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return Campaign{}, ErrNotFound
	}
	if err != nil {
		return Campaign{}, fmt.Errorf("get campaign %s: %w", id, err)
	}
	c.Status = CampaignStatus(status)
	c.CreatedAt = time.UnixMilli(createdMs).UTC()
	c.UpdatedAt = time.UnixMilli(updatedMs).UTC()
	return c, nil
}

func (s *Store) ListCampaignsByStatus(ctx context.Context, statuses ...CampaignStatus) ([]Campaign, error) {
	if len(statuses) == 0 {
		return nil, nil
	}
	query := `
		SELECT id, target_version, image_url, filter_current_version,
		       max_concurrent, failure_threshold_percent, status, halt_reason,
		       created_at, updated_at
		FROM campaigns WHERE status IN (`
	args := make([]any, len(statuses))
	for i, st := range statuses {
		if i > 0 {
			query += ","
		}
		query += "?"
		args[i] = string(st)
	}
	query += ") ORDER BY created_at ASC"

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list campaigns: %w", err)
	}
	defer rows.Close()

	var out []Campaign
	for rows.Next() {
		var c Campaign
		var status string
		var createdMs, updatedMs int64
		if err := rows.Scan(
			&c.ID, &c.TargetVersion, &c.ImageURL, &c.FilterCurrentVersion,
			&c.MaxConcurrent, &c.FailureThresholdPercent, &status, &c.HaltReason,
			&createdMs, &updatedMs,
		); err != nil {
			return nil, fmt.Errorf("scan campaign: %w", err)
		}
		c.Status = CampaignStatus(status)
		c.CreatedAt = time.UnixMilli(createdMs).UTC()
		c.UpdatedAt = time.UnixMilli(updatedMs).UTC()
		out = append(out, c)
	}
	return out, rows.Err()
}

func (s *Store) UpdateCampaignStatus(ctx context.Context, id string, status CampaignStatus, haltReason string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE campaigns SET status = ?, halt_reason = ?, updated_at = ? WHERE id = ?
	`, string(status), haltReason, time.Now().UnixMilli(), id)
	if err != nil {
		return fmt.Errorf("update campaign status: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) GetCampaignStats(ctx context.Context, campaignID string) (CampaignStats, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT state, COUNT(*) FROM campaign_devices WHERE campaign_id = ? GROUP BY state
	`, campaignID)
	if err != nil {
		return CampaignStats{}, fmt.Errorf("query campaign stats: %w", err)
	}
	defer rows.Close()

	stats := CampaignStats{
		Counts: map[DeviceState]int{
			StatePending:      0,
			StateNotified:     0,
			StateDownloadSent: 0,
			StateAccepted:     0,
			StateSucceeded:    0,
			StateFailed:       0,
			StateTimedOut:     0,
		},
	}
	for rows.Next() {
		var st string
		var cnt int
		if err := rows.Scan(&st, &cnt); err != nil {
			return CampaignStats{}, fmt.Errorf("scan stats: %w", err)
		}
		state := DeviceState(st)
		stats.Counts[state] = cnt
		stats.Total += cnt
		if state.IsInFlight() {
			stats.InFlight += cnt
		}
		if state.IsTerminal() {
			stats.Terminal += cnt
		}
	}
	if err := rows.Err(); err != nil {
		return CampaignStats{}, err
	}

	if stats.Terminal > 0 {
		failed := stats.Counts[StateFailed] + stats.Counts[StateTimedOut]
		stats.FailureRate = float64(failed) * 100.0 / float64(stats.Terminal)
	}
	return stats, nil
}
