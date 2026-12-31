package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"gateway-firmware-controller/internal/config"
	"gateway-firmware-controller/internal/metrics"
	"gateway-firmware-controller/internal/statemachine"
	"gateway-firmware-controller/internal/store"
)

type mockSim struct {
	devices []store.DeviceSeed
}

func (m *mockSim) ListDevices(_ context.Context, _ string) ([]store.DeviceSeed, error) {
	return m.devices, nil
}

func (m *mockSim) SendConnectionRequest(_ context.Context, _ string) (int, error) {
	return http.StatusAccepted, nil
}

func setupTestServer(t *testing.T) (*Server, *store.Store) {
	t.Helper()
	st, err := store.Open(context.Background(), ":memory:", 5000)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	cfg := config.Default()
	eng := statemachine.NewEngine(st, cfg)
	m := metrics.New()
	sim := &mockSim{
		devices: []store.DeviceSeed{
			{DeviceID: "GW-1", FirmwareVersion: "1.0.0"},
			{DeviceID: "GW-2", FirmwareVersion: "1.0.0"},
		},
	}
	return NewServer(st, eng, sim, m, nil), st
}

func TestCampaignAndDeviceAPIsAndMetrics(t *testing.T) {
	srv, _ := setupTestServer(t)
	h := srv.Handler()

	// 1. Create campaign -> 201 Created.
	createBody := `{"targetVersion":"2.0.0","imageUrl":"https://cdn.example.com/2.0.0.bin","deviceFilter":{"currentVersion":"1.0.0"},"maxConcurrent":2,"failureThresholdPercent":25}`
	req := httptest.NewRequest(http.MethodPost, "/campaigns", strings.NewReader(createBody))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", rec.Code, rec.Body.String())
	}

	var created campaignProgressResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if created.TotalDevices != 2 || created.Status != store.CampaignRunning {
		t.Fatalf("unexpected campaign response: %+v", created)
	}

	// 2. Device GW-1 sends PERIODIC inform -> opportunistic DOWNLOAD returned.
	informBody := `{"deviceId":"GW-1","firmwareVersion":"1.0.0","event":"PERIODIC"}`
	req = httptest.NewRequest(http.MethodPost, "/devices/GW-1/inform", strings.NewReader(informBody))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on inform, got %d: %s", rec.Code, rec.Body.String())
	}
	var informResp statemachine.InformResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &informResp)
	if len(informResp.Commands) != 1 || informResp.Commands[0].Type != "DOWNLOAD" {
		t.Fatalf("expected DOWNLOAD command, got %+v", informResp)
	}
	cmdKey := informResp.Commands[0].CommandKey

	// 3. Device GW-1 acknowledges ACCEPTED.
	ackBody, _ := json.Marshal(statemachine.CommandResponseRequest{
		CommandKey: cmdKey,
		Status:     statemachine.CommandStatusAccepted,
	})
	req = httptest.NewRequest(http.MethodPost, "/devices/GW-1/command-response", bytes.NewReader(ackBody))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on command-response, got %d", rec.Code)
	}

	// 4. Pause & Resume campaign.
	req = httptest.NewRequest(http.MethodPost, "/campaigns/"+created.ID+"/pause", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on pause, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodPost, "/campaigns/"+created.ID+"/resume", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on resume, got %d", rec.Code)
	}

	// 5. GET /campaigns/{id} reflects GW-1 ACCEPTED and GW-2 PENDING.
	req = httptest.NewRequest(http.MethodGet, "/campaigns/"+created.ID, nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on get campaign, got %d", rec.Code)
	}
	var progress campaignProgressResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &progress)
	if progress.Counts[store.StateAccepted] != 1 || progress.Counts[store.StatePending] != 1 {
		t.Fatalf("unexpected progress counts: %+v", progress.Counts)
	}

	// 6. GET /metrics exposes controller_http_requests_total with status_code and endpoint labels.
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`controller_http_requests_total{direction="inbound",endpoint="campaigns_create",method="POST",status_code="201"} 1`,
		`controller_http_requests_total{direction="inbound",endpoint="device_inform",method="POST",status_code="200"} 1`,
		`controller_http_requests_total{direction="inbound",endpoint="device_command_response",method="POST",status_code="200"} 1`,
		`controller_device_state_count{campaign_id="` + created.ID + `",state="PENDING"}`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("expected metric %q in /metrics output", want)
		}
	}
}

func TestValidationAndNotFound(t *testing.T) {
	srv, _ := setupTestServer(t)
	h := srv.Handler()

	// Invalid campaign payload -> 400.
	req := httptest.NewRequest(http.MethodPost, "/campaigns", strings.NewReader(`{"targetVersion":"","maxConcurrent":0}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}

	// Unknown campaign -> 404.
	req = httptest.NewRequest(http.MethodGet, "/campaigns/does-not-exist", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}
