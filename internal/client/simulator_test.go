package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gateway-firmware-controller/internal/config"
)

func TestHTTPSimulatorClient(t *testing.T) {
	var observed []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/devices":
			if r.URL.Query().Get("version") != "1.0.0" {
				http.Error(w, "bad version", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"deviceId":"GW-1","firmwareVersion":"1.0.0"},{"deviceId":"GW-2","firmwareVersion":"1.0.0"}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/devices/GW-1/connection-request":
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"delivered":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/devices/GW-404/connection-request":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cfg := config.Default().Simulator
	cfg.BaseURL = srv.URL

	cli := NewHTTPSimulatorClient(cfg, func(endpoint, method, status string, _ time.Duration) {
		observed = append(observed, endpoint+":"+method+":"+status)
	})

	ctx := context.Background()
	devices, err := cli.ListDevices(ctx, "1.0.0")
	if err != nil || len(devices) != 2 || devices[0].DeviceID != "GW-1" {
		t.Fatalf("unexpected devices: %+v err=%v", devices, err)
	}

	status, err := cli.SendConnectionRequest(ctx, "GW-1")
	if err != nil || status != http.StatusAccepted {
		t.Fatalf("expected 202, got status=%d err=%v", status, err)
	}

	status, err = cli.SendConnectionRequest(ctx, "GW-404")
	if err == nil || status != http.StatusNotFound {
		t.Fatalf("expected 404 error, got status=%d err=%v", status, err)
	}

	if len(observed) != 3 || observed[0] != "list_devices:GET:200" || observed[1] != "connection_request:POST:202" || observed[2] != "connection_request:POST:404" {
		t.Fatalf("unexpected observer calls: %+v", observed)
	}
}
