// Package statemachine implements the atomic, idempotent gateway upgrade
// lifecycle transitions driven by device informs and command responses.
package statemachine

import "gateway-firmware-controller/internal/store"

// Device inform event types emitted by the gateway simulator.
const (
	EventBoot              = "BOOT"
	EventConnectionRequest = "CONNECTION_REQUEST"
	EventPeriodic          = "PERIODIC"
	EventTransferComplete  = "TRANSFER_COMPLETE"
)

// Command response statuses and well-known rejection reasons.
const (
	CommandStatusAccepted = "ACCEPTED"
	CommandStatusRejected = "REJECTED"
	RejectReasonBusy      = "BUSY"
)

const CommandTypeDownload = "DOWNLOAD"

// TransferCompletePayload matches the simulator's JSON schema, where startTime
// and completeTime are Unix epoch seconds encoded as JSON floats.
type TransferCompletePayload struct {
	CommandKey   string  `json:"commandKey"`
	FaultCode    int     `json:"faultCode"`
	StartTime    float64 `json:"startTime"`
	CompleteTime float64 `json:"completeTime"`
}

// InformRequest is the payload sent by POST /devices/{deviceId}/inform.
type InformRequest struct {
	DeviceID         string                   `json:"deviceId"`
	FirmwareVersion  string                   `json:"firmwareVersion"`
	Event            string                   `json:"event"`
	TransferComplete *TransferCompletePayload `json:"transferComplete,omitempty"`
}

// Command is returned inside the inform response's commands array.
type Command struct {
	Type          string `json:"type"`
	CommandKey    string `json:"commandKey"`
	URL           string `json:"url"`
	TargetVersion string `json:"targetVersion"`
}

// InformResponse is the wire response returned to the device.
type InformResponse struct {
	Commands []Command `json:"commands"`
}

// InformResult carries the wire commands plus transition metadata for metrics/logging.
type InformResult struct {
	Commands             []Command
	CampaignID           string
	PreviousState        store.DeviceState
	NewState             store.DeviceState
	Duplicate            bool
	LateTransferComplete bool
}

// CommandResponseRequest is the payload sent by POST /devices/{deviceId}/command-response.
type CommandResponseRequest struct {
	CommandKey string `json:"commandKey"`
	Status     string `json:"status"`
	Reason     string `json:"reason,omitempty"`
}

// CommandResponseResult carries transition metadata for metrics/logging.
type CommandResponseResult struct {
	CampaignID    string
	PreviousState store.DeviceState
	NewState      store.DeviceState
	Duplicate     bool
	Retried       bool
}
