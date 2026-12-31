// Package client provides the outbound HTTP client for the gateway simulator
// (fleet discovery at campaign creation and connection-request nudges).
package client

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/store"
)

// SimulatorClient abstracts outbound controller->device calls so the scheduler
// and operator API can be tested deterministically without a live simulator.
type SimulatorClient interface {
	ListDevices(ctx context.Context, version string) ([]store.DeviceSeed, error)
	SendConnectionRequest(ctx context.Context, deviceID string) (int, error)
}

// RequestObserver records outbound HTTP metrics (endpoint, method, status_code, duration).
type RequestObserver func(endpoint, method, statusCode string, duration time.Duration)

type HTTPSimulatorClient struct {
	baseURL    string
	httpClient *http.Client
	observer   RequestObserver
}

func NewHTTPSimulatorClient(cfg config.SimulatorConfig, observer RequestObserver) *HTTPSimulatorClient {
	transport := &http.Transport{
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConns,
		IdleConnTimeout:     90 * time.Second,
	}
	return &HTTPSimulatorClient{
		baseURL: strings.TrimRight(cfg.BaseURL, "/"),
		httpClient: &http.Client{
			Timeout:   time.Duration(cfg.HTTPTimeoutSec) * time.Second,
			Transport: transport,
		},
		observer: observer,
	}
}

type simulatorDeviceDTO struct {
	DeviceID        string `json:"deviceId"`
	FirmwareVersion string `json:"firmwareVersion"`
}

// ListDevices fetches eligible gateways matching firmwareVersion from the simulator.
// Called once at campaign creation (never polled for upgrade completion).
func (c *HTTPSimulatorClient) ListDevices(ctx context.Context, version string) ([]store.DeviceSeed, error) {
	start := time.Now()
	endpoint := c.baseURL + "/devices"
	if version != "" {
		endpoint += "?version=" + url.QueryEscape(version)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build list devices request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.observe("list_devices", http.MethodGet, "network_error", time.Since(start))
		return nil, fmt.Errorf("list devices request: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	c.observe("list_devices", http.MethodGet, strconv.Itoa(resp.StatusCode), time.Since(start))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("list devices returned status %d", resp.StatusCode)
	}

	var dtos []simulatorDeviceDTO
	if err := json.NewDecoder(resp.Body).Decode(&dtos); err != nil {
		return nil, fmt.Errorf("decode devices response: %w", err)
	}

	out := make([]store.DeviceSeed, len(dtos))
	for i, d := range dtos {
		out[i] = store.DeviceSeed{
			DeviceID:        d.DeviceID,
			FirmwareVersion: d.FirmwareVersion,
		}
	}
	return out, nil
}

// SendConnectionRequest sends a wake-up nudge to a gateway. HTTP 202 indicates
// delivery to the simulator only; it does not guarantee the gateway will inform.
func (c *HTTPSimulatorClient) SendConnectionRequest(ctx context.Context, deviceID string) (int, error) {
	start := time.Now()
	endpoint := fmt.Sprintf("%s/devices/%s/connection-request", c.baseURL, url.PathEscape(deviceID))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return 0, fmt.Errorf("build connection-request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		c.observe("connection_request", http.MethodPost, "network_error", time.Since(start))
		return 0, fmt.Errorf("connection-request for %s: %w", deviceID, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	c.observe("connection_request", http.MethodPost, strconv.Itoa(resp.StatusCode), time.Since(start))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("connection-request for %s returned status %d", deviceID, resp.StatusCode)
	}
	return resp.StatusCode, nil
}

func (c *HTTPSimulatorClient) observe(endpoint, method, status string, d time.Duration) {
	if c.observer != nil {
		c.observer(endpoint, method, status, d)
	}
}
