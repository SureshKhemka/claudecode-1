// Package metrics defines a thin metrics interface so that pool internals can
// record observations without taking a hard dependency on any specific metrics
// library (Prometheus, OpenTelemetry, Datadog, etc.).
//
// The NoopRecorder implementation is used by default and in tests.
// Replace it with a real implementation at wire-up time in main.go.
package metrics

import "time"

// Recorder is the metrics interface used throughout the sandbox pool.
// All methods must be safe for concurrent use and must never block or panic.
type Recorder interface {
	// IncCounter increments a counter by 1.
	// labels are key-value pairs: IncCounter("sandbox.acquired", "type", "default")
	IncCounter(name string, labels ...string)

	// AddCounter increments a counter by delta.
	AddCounter(name string, delta float64, labels ...string)

	// SetGauge sets an absolute gauge value.
	SetGauge(name string, value float64, labels ...string)

	// ObserveDuration records a duration observation (histogram/summary).
	ObserveDuration(name string, d time.Duration, labels ...string)
}

// NoopRecorder discards all observations. Safe for use in tests and as a
// zero-value default.
type NoopRecorder struct{}

func (NoopRecorder) IncCounter(_ string, _ ...string)                        {}
func (NoopRecorder) AddCounter(_ string, _ float64, _ ...string)             {}
func (NoopRecorder) SetGauge(_ string, _ float64, _ ...string)               {}
func (NoopRecorder) ObserveDuration(_ string, _ time.Duration, _ ...string)  {}

// Metric name constants used by the pool and API packages. Centralising them
// here avoids typo-driven inconsistencies.
const (
	// Counters
	MetricSandboxAcquired    = "sandbox_pool.sandbox.acquired"
	MetricSandboxReleased    = "sandbox_pool.sandbox.released"
	MetricSandboxProvisioned = "sandbox_pool.sandbox.provisioned"
	MetricSandboxDeleted     = "sandbox_pool.sandbox.deleted"
	MetricSandboxFailed      = "sandbox_pool.sandbox.failed"
	MetricLeaseExpired       = "sandbox_pool.lease.expired"
	MetricAcquireTimeout     = "sandbox_pool.acquire.timeout"
	MetricCircuitBreakerOpen = "sandbox_pool.circuit_breaker.open"

	// Gauges
	MetricPoolReady        = "sandbox_pool.pool.ready"
	MetricPoolLeased       = "sandbox_pool.pool.leased"
	MetricPoolProvisioning = "sandbox_pool.pool.provisioning"
	MetricPoolFailed       = "sandbox_pool.pool.failed"
	MetricPoolPending      = "sandbox_pool.pool.pending_requests"
	MetricUtilization      = "sandbox_pool.pool.utilization"

	// Durations (histograms)
	MetricAcquireLatency   = "sandbox_pool.acquire.latency"
	MetricProvisionLatency = "sandbox_pool.provision.latency"
	MetricReclaimLatency   = "sandbox_pool.reclaim.latency"
)
