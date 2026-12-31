package store

import "time"

type CampaignStatus string

const (
	CampaignRunning   CampaignStatus = "RUNNING"
	CampaignPaused    CampaignStatus = "PAUSED"
	CampaignHalted    CampaignStatus = "HALTED"
	CampaignCompleted CampaignStatus = "COMPLETED"
)

type DeviceState string

const (
	StatePending      DeviceState = "PENDING"
	StateNotified     DeviceState = "NOTIFIED"
	StateDownloadSent DeviceState = "DOWNLOAD_SENT"
	StateAccepted     DeviceState = "ACCEPTED"
	StateSucceeded    DeviceState = "SUCCEEDED"
	StateFailed       DeviceState = "FAILED"
	StateTimedOut     DeviceState = "TIMED_OUT"
)

// IsInFlight reports whether the device currently occupies a maxConcurrent slot.
func (s DeviceState) IsInFlight() bool {
	return s == StateNotified || s == StateDownloadSent || s == StateAccepted
}

// IsTerminal reports whether the device has reached a final campaign outcome.
func (s DeviceState) IsTerminal() bool {
	return s == StateSucceeded || s == StateFailed || s == StateTimedOut
}

type Campaign struct {
	ID                      string         `json:"id"`
	TargetVersion           string         `json:"targetVersion"`
	ImageURL                string         `json:"imageUrl"`
	FilterCurrentVersion    string         `json:"filterCurrentVersion"`
	MaxConcurrent           int            `json:"maxConcurrent"`
	FailureThresholdPercent float64        `json:"failureThresholdPercent"`
	Status                  CampaignStatus `json:"status"`
	HaltReason              string         `json:"haltReason,omitempty"`
	CreatedAt               time.Time      `json:"createdAt"`
	UpdatedAt               time.Time      `json:"updatedAt"`
}

type DeviceSeed struct {
	DeviceID        string
	FirmwareVersion string
}

type CampaignDevice struct {
	CampaignID               string
	DeviceID                 string
	InitialVersion           string
	CurrentVersion           string
	State                    DeviceState
	CommandKey               string
	NotifyRetries            int
	DownloadSendRetries      int
	BusyRetries              int
	StateDeadline            *time.Time
	NextEligibleAt           time.Time
	FaultCode                *int
	LastReason               string
	TransferCompleteReceived bool
	DownloadStartTime        *float64
	DownloadCompleteTime     *float64
	UpdatedAt                time.Time
}

type CampaignStats struct {
	Counts        map[DeviceState]int `json:"counts"`
	Total         int                 `json:"total"`
	InFlight      int                 `json:"inFlight"`
	Terminal      int                 `json:"terminal"`
	FailureRate   float64             `json:"failureRatePercent"`
}
