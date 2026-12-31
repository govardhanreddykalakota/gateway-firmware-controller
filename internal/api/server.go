// Package api implements the Device, Operator, and Observability HTTP handlers
// using Go's standard net/http ServeMux with endpoint-level Prometheus metrics.
package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"gateway-firmware-controller/internal/client"
	"gateway-firmware-controller/internal/metrics"
	"gateway-firmware-controller/internal/statemachine"
	"gateway-firmware-controller/internal/store"
)

type Server struct {
	store   *store.Store
	engine  *statemachine.Engine
	sim     client.SimulatorClient
	metrics *metrics.Metrics
	logger  *slog.Logger
	mux     *http.ServeMux
}

func NewServer(
	st *store.Store,
	eng *statemachine.Engine,
	sim client.SimulatorClient,
	m *metrics.Metrics,
	logger *slog.Logger,
) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		store:   st,
		engine:  eng,
		sim:     sim,
		metrics: m,
		logger:  logger,
		mux:     http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) registerRoutes() {
	// Device -> Controller APIs
	s.handle("POST /devices/{deviceId}/inform", "device_inform", s.handleDeviceInform)
	s.handle("POST /devices/{deviceId}/command-response", "device_command_response", s.handleCommandResponse)

	// Operator APIs
	s.handle("POST /campaigns", "campaigns_create", s.handleCreateCampaign)
	s.handle("GET /campaigns/{id}", "campaigns_get", s.handleGetCampaign)
	s.handle("POST /campaigns/{id}/pause", "campaigns_pause", s.handlePauseCampaign)
	s.handle("POST /campaigns/{id}/resume", "campaigns_resume", s.handleResumeCampaign)

	// Observability & health
	s.handle("GET /healthz", "healthz", s.handleHealthz)
	if s.metrics != nil {
		s.mux.Handle("GET /metrics", s.metrics.Handler())
	}
}

// handle wraps each route with status-code capture and Prometheus instrumentation
// keyed by logical endpoint name (avoiding high-cardinality ID labels).
func (s *Server) handle(pattern, endpoint string, fn http.HandlerFunc) {
	s.mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		fn(rw, r)
		if s.metrics != nil {
			s.metrics.ObserveInbound(endpoint, r.Method, strconv.Itoa(rw.status), time.Since(start))
		}
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// handleDeviceInform processes gateway session callbacks and returns any pending DOWNLOAD.
func (s *Server) handleDeviceInform(w http.ResponseWriter, r *http.Request) {
	deviceID := r.PathValue("deviceId")
	var req statemachine.InformRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload: "+err.Error())
		return
	}
	if req.DeviceID == "" {
		req.DeviceID = deviceID
	}
	if req.DeviceID != deviceID {
		writeError(w, http.StatusBadRequest, "deviceId mismatch between path and body")
		return
	}
	if req.Event == "" {
		writeError(w, http.StatusBadRequest, "event is required")
		return
	}

	res, err := s.engine.HandleInform(r.Context(), req)
	if err != nil {
		s.logger.Error("handle inform failed", "device_id", deviceID, "event", req.Event, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to process inform")
		return
	}

	if s.metrics != nil {
		if res.Duplicate {
			s.metrics.DuplicateCallbacks.WithLabelValues("device_inform").Inc()
		}
		if res.LateTransferComplete {
			s.metrics.LateTransferTotal.Inc()
		}
	}

	writeJSON(w, http.StatusOK, statemachine.InformResponse{Commands: res.Commands})
}

// handleCommandResponse records ACCEPTED/REJECTED acknowledgements correlated by commandKey.
func (s *Server) handleCommandResponse(w http.ResponseWriter, r *http.Request) {
	deviceID := r.PathValue("deviceId")
	var req statemachine.CommandResponseRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload: "+err.Error())
		return
	}
	if req.CommandKey == "" || req.Status == "" {
		writeError(w, http.StatusBadRequest, "commandKey and status are required")
		return
	}
	if req.Status != statemachine.CommandStatusAccepted && req.Status != statemachine.CommandStatusRejected {
		writeError(w, http.StatusBadRequest, "status must be ACCEPTED or REJECTED")
		return
	}

	res, err := s.engine.HandleCommandResponse(r.Context(), deviceID, req)
	if err != nil {
		s.logger.Error("handle command-response failed", "device_id", deviceID, "command_key", req.CommandKey, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to process command response")
		return
	}

	if s.metrics != nil {
		if res.Duplicate {
			s.metrics.DuplicateCallbacks.WithLabelValues("device_command_response").Inc()
		}
		if res.Retried {
			s.metrics.RetriesTotal.WithLabelValues("BUSY").Inc()
		}
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

type createCampaignRequest struct {
	TargetVersion           string             `json:"targetVersion"`
	ImageURL                string             `json:"imageUrl"`
	DeviceFilter            deviceFilterParams `json:"deviceFilter"`
	MaxConcurrent           int                `json:"maxConcurrent"`
	FailureThresholdPercent float64            `json:"failureThresholdPercent"`
}

type deviceFilterParams struct {
	CurrentVersion string `json:"currentVersion"`
}

type campaignProgressResponse struct {
	ID                      string                    `json:"id"`
	Status                  store.CampaignStatus      `json:"status"`
	HaltReason              string                    `json:"haltReason,omitempty"`
	TargetVersion           string                    `json:"targetVersion"`
	ImageURL                string                    `json:"imageUrl"`
	FilterCurrentVersion    string                    `json:"filterCurrentVersion"`
	MaxConcurrent           int                       `json:"maxConcurrent"`
	FailureThresholdPercent float64                   `json:"failureThresholdPercent"`
	TotalDevices            int                       `json:"totalDevices"`
	InFlight                int                       `json:"inFlight"`
	Terminal                int                       `json:"terminal"`
	FailureRatePercent      float64                   `json:"failureRatePercent"`
	Counts                  map[store.DeviceState]int `json:"counts"`
	CreatedAt               time.Time                 `json:"createdAt"`
	UpdatedAt               time.Time                 `json:"updatedAt"`
}

// handleCreateCampaign snapshots matching devices from the simulator once and seeds the campaign.
func (s *Server) handleCreateCampaign(w http.ResponseWriter, r *http.Request) {
	var req createCampaignRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON payload: "+err.Error())
		return
	}
	if req.TargetVersion == "" || req.ImageURL == "" {
		writeError(w, http.StatusBadRequest, "targetVersion and imageUrl are required")
		return
	}
	if req.MaxConcurrent <= 0 {
		writeError(w, http.StatusBadRequest, "maxConcurrent must be > 0")
		return
	}
	if req.FailureThresholdPercent < 0 || req.FailureThresholdPercent > 100 {
		writeError(w, http.StatusBadRequest, "failureThresholdPercent must be between 0 and 100")
		return
	}

	// Discover eligible fleet once from simulator at campaign creation.
	devices, err := s.sim.ListDevices(r.Context(), req.DeviceFilter.CurrentVersion)
	if err != nil {
		s.logger.Error("failed to list devices from simulator", "version", req.DeviceFilter.CurrentVersion, "err", err)
		writeError(w, http.StatusBadGateway, "failed to discover devices from simulator")
		return
	}

	id, err := generateCampaignID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to generate campaign id")
		return
	}

	now := time.Now().UTC()
	status := store.CampaignRunning
	if len(devices) == 0 {
		status = store.CampaignCompleted
	}

	campaign := store.Campaign{
		ID:                      id,
		TargetVersion:           req.TargetVersion,
		ImageURL:                req.ImageURL,
		FilterCurrentVersion:    req.DeviceFilter.CurrentVersion,
		MaxConcurrent:           req.MaxConcurrent,
		FailureThresholdPercent: req.FailureThresholdPercent,
		Status:                  status,
		CreatedAt:               now,
		UpdatedAt:               now,
	}

	if err := s.store.CreateCampaign(r.Context(), campaign, devices); err != nil {
		s.logger.Error("failed to persist campaign", "campaign_id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to create campaign")
		return
	}

	stats, err := s.store.GetCampaignStats(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load campaign stats")
		return
	}
	if s.metrics != nil {
		s.metrics.OnCampaignStats(id, stats)
	}

	s.logger.Info("campaign created",
		"campaign_id", id,
		"target_version", req.TargetVersion,
		"filter_version", req.DeviceFilter.CurrentVersion,
		"total_devices", len(devices),
		"max_concurrent", req.MaxConcurrent,
		"failure_threshold_percent", req.FailureThresholdPercent,
	)

	writeJSON(w, http.StatusCreated, buildProgressResponse(campaign, stats))
}

func (s *Server) handleGetCampaign(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	campaign, err := s.store.GetCampaign(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "campaign not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load campaign")
		return
	}

	stats, err := s.store.GetCampaignStats(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load campaign stats")
		return
	}

	writeJSON(w, http.StatusOK, buildProgressResponse(campaign, stats))
}

// handlePauseCampaign stops new dispatches while letting in-flight upgrades finish.
func (s *Server) handlePauseCampaign(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	campaign, err := s.store.GetCampaign(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "campaign not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load campaign")
		return
	}

	switch campaign.Status {
	case store.CampaignPaused:
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": store.CampaignPaused})
		return
	case store.CampaignCompleted, store.CampaignHalted:
		writeError(w, http.StatusConflict, fmt.Sprintf("cannot pause campaign in state %s", campaign.Status))
		return
	}

	if err := s.store.UpdateCampaignStatus(r.Context(), id, store.CampaignPaused, ""); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to pause campaign")
		return
	}
	s.logger.Info("campaign paused", "campaign_id", id)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": store.CampaignPaused})
}

// handleResumeCampaign restarts a PAUSED or operator-cleared HALTED campaign.
func (s *Server) handleResumeCampaign(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	campaign, err := s.store.GetCampaign(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "campaign not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to load campaign")
		return
	}

	switch campaign.Status {
	case store.CampaignRunning:
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": store.CampaignRunning})
		return
	case store.CampaignCompleted:
		writeError(w, http.StatusConflict, "cannot resume a completed campaign")
		return
	}

	// Allows resuming both PAUSED and operator-investigated HALTED campaigns.
	if err := s.store.UpdateCampaignStatus(r.Context(), id, store.CampaignRunning, ""); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to resume campaign")
		return
	}
	s.logger.Info("campaign resumed", "campaign_id", id, "previous_status", campaign.Status)
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "status": store.CampaignRunning})
}

func buildProgressResponse(c store.Campaign, st store.CampaignStats) campaignProgressResponse {
	return campaignProgressResponse{
		ID:                      c.ID,
		Status:                  c.Status,
		HaltReason:              c.HaltReason,
		TargetVersion:           c.TargetVersion,
		ImageURL:                c.ImageURL,
		FilterCurrentVersion:    c.FilterCurrentVersion,
		MaxConcurrent:           c.MaxConcurrent,
		FailureThresholdPercent: c.FailureThresholdPercent,
		TotalDevices:            st.Total,
		InFlight:                st.InFlight,
		Terminal:                st.Terminal,
		FailureRatePercent:      st.FailureRate,
		Counts:                  st.Counts,
		CreatedAt:               c.CreatedAt,
		UpdatedAt:               c.UpdatedAt,
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// Cap request bodies at 1 MiB to guard against malformed/oversized payloads.
func decodeJSON(r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	return dec.Decode(dst)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func generateCampaignID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "camp-" + hex.EncodeToString(b[:]), nil
}
