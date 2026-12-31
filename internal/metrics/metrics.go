// Package metrics exposes Prometheus instrumentation for inbound/outbound HTTP
// traffic (broken down by endpoint type and status code) and campaign/device
// state-machine observability.
package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"gateway-firmware-controller/internal/store"
)

type Metrics struct {
	registry *prometheus.Registry

	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec

	DeviceStateCount   *prometheus.GaugeVec
	CampaignFailRate   *prometheus.GaugeVec
	DuplicateCallbacks *prometheus.CounterVec
	LateTransferTotal  prometheus.Counter
	RetriesTotal       *prometheus.CounterVec
	TimeoutsTotal      *prometheus.CounterVec
}

func New() *Metrics {
	// Dedicated registry keeps tests isolated from global Prometheus state.
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		registry: reg,
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "controller_http_requests_total",
			Help: "Total inbound and outbound HTTP requests by endpoint type, method, and status code.",
		}, []string{"direction", "endpoint", "method", "status_code"}),

		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "controller_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds by direction and endpoint type.",
			Buckets: prometheus.DefBuckets,
		}, []string{"direction", "endpoint", "method"}),

		DeviceStateCount: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "controller_device_state_count",
			Help: "Current number of devices in each state per campaign.",
		}, []string{"campaign_id", "state"}),

		CampaignFailRate: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "controller_campaign_failure_rate_percent",
			Help: "Current terminal failure rate percentage per campaign.",
		}, []string{"campaign_id"}),

		DuplicateCallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "controller_duplicate_callbacks_total",
			Help: "Duplicate or out-of-order device callbacks handled idempotently.",
		}, []string{"endpoint"}),

		LateTransferTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "controller_late_transfer_complete_total",
			Help: "Late TRANSFER_COMPLETE callbacks recorded after terminal state resolution.",
		}),

		RetriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "controller_retries_total",
			Help: "Device state retries triggered by timeout or BUSY rejection.",
		}, []string{"from_state"}),

		TimeoutsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "controller_timeouts_total",
			Help: "Devices transitioned to terminal TIMED_OUT by waiting state.",
		}, []string{"from_state"}),
	}

	reg.MustRegister(
		m.HTTPRequestsTotal,
		m.HTTPRequestDuration,
		m.DeviceStateCount,
		m.CampaignFailRate,
		m.DuplicateCallbacks,
		m.LateTransferTotal,
		m.RetriesTotal,
		m.TimeoutsTotal,
	)

	return m
}

// Handler returns the Prometheus scrape HTTP handler for GET /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{})
}

func (m *Metrics) ObserveInbound(endpoint, method, statusCode string, duration time.Duration) {
	m.HTTPRequestsTotal.WithLabelValues("inbound", endpoint, method, statusCode).Inc()
	m.HTTPRequestDuration.WithLabelValues("inbound", endpoint, method).Observe(duration.Seconds())
}

// ObserveOutbound matches client.RequestObserver for outbound simulator calls.
func (m *Metrics) ObserveOutbound(endpoint, method, statusCode string, duration time.Duration) {
	m.HTTPRequestsTotal.WithLabelValues("outbound", endpoint, method, statusCode).Inc()
	m.HTTPRequestDuration.WithLabelValues("outbound", endpoint, method).Observe(duration.Seconds())
}

// OnSweep implements scheduler.Observer.
func (m *Metrics) OnSweep(res store.SweepResult) {
	for st, count := range res.Retries {
		if count > 0 {
			m.RetriesTotal.WithLabelValues(string(st)).Add(float64(count))
		}
	}
	for st, count := range res.Timeouts {
		if count > 0 {
			m.TimeoutsTotal.WithLabelValues(string(st)).Add(float64(count))
		}
	}
}

// OnCampaignStats implements scheduler.Observer.
func (m *Metrics) OnCampaignStats(campaignID string, stats store.CampaignStats) {
	for state, count := range stats.Counts {
		m.DeviceStateCount.WithLabelValues(campaignID, string(state)).Set(float64(count))
	}
	m.CampaignFailRate.WithLabelValues(campaignID).Set(stats.FailureRate)
}
