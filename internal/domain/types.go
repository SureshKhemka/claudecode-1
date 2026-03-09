// Package domain contains the core types and interfaces for the sandbox pool.
// All other packages depend on this one; it has no internal dependencies.
package domain

import (
	"context"
	"errors"
	"time"
)

// ---------------------------------------------------------------------------
// Sentinel errors
// ---------------------------------------------------------------------------

var (
	// ErrPoolDrained is returned when no sandbox is ready and the caller's
	// context expires before one becomes available.
	ErrPoolDrained = errors.New("sandbox pool: no ready sandbox available")

	// ErrLeaseNotFound is returned when an unknown or already-returned token
	// is presented to ReleaseSandbox or RenewLease.
	ErrLeaseNotFound = errors.New("sandbox pool: lease token not found")

	// ErrLeaseExpired is returned when a valid-but-expired token is presented.
	ErrLeaseExpired = errors.New("sandbox pool: lease has expired")

	// ErrSandboxNotFound is returned by the store for unknown sandbox IDs.
	ErrSandboxNotFound = errors.New("sandbox pool: sandbox not found")

	// ErrVersionConflict is returned by the store when an optimistic-concurrency
	// update finds a stale version.
	ErrVersionConflict = errors.New("sandbox pool: version conflict (stale update)")

	// ErrCircuitOpen is returned when the circuit breaker is open.
	ErrCircuitOpen = errors.New("sandbox pool: infrastructure circuit breaker open")

	// ErrProvisionTimeout is returned when a sandbox does not reach READY within
	// the configured provision timeout.
	ErrProvisionTimeout = errors.New("sandbox pool: sandbox did not become ready in time")

	// ErrPendingQueueFull is returned when the pending-request queue is full.
	ErrPendingQueueFull = errors.New("sandbox pool: pending request queue full")
)

// ---------------------------------------------------------------------------
// Sandbox state machine
// ---------------------------------------------------------------------------

// SandboxState is the lifecycle state of a sandbox.
type SandboxState string

const (
	// StateProvisioning — sandbox has been requested from the infra API and
	// is being started.
	StateProvisioning SandboxState = "PROVISIONING"

	// StateReady — sandbox is healthy and waiting in the pool.
	StateReady SandboxState = "READY"

	// StateLeased — sandbox is currently held by a consumer.
	StateLeased SandboxState = "LEASED"

	// StateReclaiming — sandbox has been returned and is being cleaned up
	// asynchronously.
	StateReclaiming SandboxState = "RECLAIMING"

	// StateDeleting — reclamation is complete; the infra resource is being
	// deleted.
	StateDeleting SandboxState = "DELETING"

	// StateFailed — sandbox could not be provisioned or passed a health check.
	StateFailed SandboxState = "FAILED"
)

// ---------------------------------------------------------------------------
// Core value types
// ---------------------------------------------------------------------------

// Sandbox is the pool's internal representation of a single sandbox resource.
type Sandbox struct {
	ID          string
	State       SandboxState
	SandboxType string
	Region      string
	Zone        string

	// Endpoint is the address consumers use to connect to the sandbox.
	Endpoint string

	// Lifecycle timestamps
	CreatedAt   time.Time
	ReadyAt     *time.Time
	LeasedAt    *time.Time
	LeaseExpiry *time.Time

	// Lease info (populated when State == StateLeased)
	LeaseToken string
	ConsumerID string

	// FailReason is set when State == StateFailed.
	FailReason string

	// Metadata carries arbitrary labels propagated from the infra layer.
	Metadata map[string]string

	// Version is an opaque monotonic counter used for optimistic concurrency
	// control in the store. Callers must not set this manually.
	Version int64
}

// Lease is the value returned to a consumer after a successful AcquireSandbox.
type Lease struct {
	Token      string
	SandboxID  string
	Endpoint   string
	ConsumerID string
	IssuedAt   time.Time
	ExpiresAt  time.Time
}

// PoolStats is a snapshot of pool state used by the capacity controller and
// the /pool/stats endpoint.
type PoolStats struct {
	Total          int
	Ready          int
	Leased         int
	Provisioning   int
	Reclaiming     int
	Failed         int
	UtilizationPct float64
	PendingQueue   int // consumers waiting for a sandbox
}

// ScalingAction is the direction of a capacity decision.
type ScalingAction string

const (
	ScaleUp   ScalingAction = "SCALE_UP"
	ScaleDown ScalingAction = "SCALE_DOWN"
	NoAction  ScalingAction = "NO_ACTION"
)

// ScalingDecision is the output of CapacityController.Evaluate.
type ScalingDecision struct {
	Action     ScalingAction
	TargetSize int // desired total (ready + leased) after scaling
	Delta      int // number of sandboxes to add (positive) or remove (negative)
	Reason     string
}

// SandboxFilter is used to query the store.
type SandboxFilter struct {
	States []SandboxState
	Region string
}

// ---------------------------------------------------------------------------
// Infrastructure provider types
// ---------------------------------------------------------------------------

// InfraState is the raw state reported by the infrastructure API.
type InfraState string

const (
	InfraStateStarting InfraState = "STARTING"
	InfraStateRunning  InfraState = "RUNNING"
	InfraStateStopped  InfraState = "STOPPED"
	InfraStateFailed   InfraState = "FAILED"
	InfraStateUnknown  InfraState = "UNKNOWN"
)

// ResourceSpec describes the compute resources for a sandbox.
type ResourceSpec struct {
	CPUMillicores int
	MemoryMB      int
	StorageGB     int
}

// CreateSandboxRequest is the request sent to InfrastructureProvider.CreateSandbox.
type CreateSandboxRequest struct {
	// RequestID is an idempotency key; the provider should return the same
	// SandboxInfo if it receives a duplicate RequestID.
	RequestID   string
	Region      string
	Zone        string
	SandboxType string
	Resources   ResourceSpec
	Labels      map[string]string
	// Timeout is how long the caller is willing to wait for the API call
	// itself (not for the sandbox to become ready).
	Timeout time.Duration
}

// SandboxInfo is the raw sandbox descriptor returned by the infra API.
type SandboxInfo struct {
	ID       string
	Endpoint string
	Region   string
	Zone     string
	State    InfraState
	Labels   map[string]string
}

// SandboxStatus is the result of InfrastructureProvider.GetSandboxStatus.
type SandboxStatus struct {
	ID       string
	State    InfraState
	Endpoint string
	Message  string
}

// ListOptions parameterises InfrastructureProvider.ListSandboxes.
type ListOptions struct {
	Region        string
	LabelSelector map[string]string
	Limit         int
}

// SandboxEventType is the kind of event emitted by the infra watcher.
type SandboxEventType string

const (
	EventCreated SandboxEventType = "CREATED"
	EventRunning SandboxEventType = "RUNNING"
	EventFailed  SandboxEventType = "FAILED"
	EventDeleted SandboxEventType = "DELETED"
)

// SandboxEvent is a change notification from the infra layer.
type SandboxEvent struct {
	SandboxID string
	EventType SandboxEventType
	State     InfraState
	Message   string
	Timestamp time.Time
}

// ---------------------------------------------------------------------------
// Primary interfaces
// ---------------------------------------------------------------------------

// InfrastructureProvider is the abstraction over the Kubernetes cluster API.
// Implementations are expected to be safe for concurrent use.
type InfrastructureProvider interface {
	// CreateSandbox requests a new sandbox from the infrastructure. The call
	// returns once the API has accepted the request; the sandbox may not yet
	// be running. Use WatchSandboxEvents or poll GetSandboxStatus for readiness.
	CreateSandbox(ctx context.Context, req CreateSandboxRequest) (*SandboxInfo, error)

	// DeleteSandbox tears down the sandbox with the given ID. The call is
	// idempotent: deleting an already-deleted sandbox returns nil.
	DeleteSandbox(ctx context.Context, sandboxID string) error

	// GetSandboxStatus returns the current raw status of a sandbox.
	GetSandboxStatus(ctx context.Context, sandboxID string) (*SandboxStatus, error)

	// ListSandboxes returns all sandboxes visible to this provider, filtered
	// by the supplied options.
	ListSandboxes(ctx context.Context, opts ListOptions) ([]SandboxInfo, error)

	// WatchSandboxEvents returns a channel that emits lifecycle events for all
	// sandboxes managed by this provider. The channel is closed when ctx is
	// cancelled. Callers must drain the channel promptly to avoid head-of-line
	// blocking.
	WatchSandboxEvents(ctx context.Context) (<-chan SandboxEvent, error)

	// HealthCheck verifies that the provider can reach the infrastructure API.
	HealthCheck(ctx context.Context) error
}

// SandboxStore manages durable sandbox state. The in-memory implementation is
// suitable for single-node deployments; a Redis-backed implementation is used
// for multi-replica deployments.
type SandboxStore interface {
	// Save creates or fully replaces a sandbox record.
	Save(ctx context.Context, sandbox *Sandbox) error

	// Get retrieves a sandbox by ID.
	Get(ctx context.Context, id string) (*Sandbox, error)

	// List returns sandboxes matching the filter.
	List(ctx context.Context, filter SandboxFilter) ([]*Sandbox, error)

	// Delete removes a sandbox record.
	Delete(ctx context.Context, id string) error

	// UpdateState performs a compare-and-swap state transition. It calls
	// mutate(sandbox) after verifying that sandbox.Version == expectedVersion,
	// increments Version, and persists the record. Returns ErrVersionConflict
	// if the version does not match (concurrent modification).
	UpdateState(
		ctx context.Context,
		id string,
		expectedVersion int64,
		newState SandboxState,
		mutate func(*Sandbox),
	) error
}

// PoolManager is the primary interface for sandbox consumers and operators.
type PoolManager interface {
	// AcquireSandbox returns a ready sandbox. The implementation targets
	// < 50 ms p99 for the hot path (sandbox available in the ready queue).
	// It returns ErrPoolDrained if ctx expires before a sandbox is available.
	AcquireSandbox(ctx context.Context, req AcquireRequest) (*Lease, error)

	// ReleaseSandbox marks the sandbox as dirty and schedules asynchronous
	// reclamation and replacement. Returns immediately (202 semantics).
	ReleaseSandbox(ctx context.Context, token string) error

	// RenewLease extends the lease TTL by extension. Returns the updated Lease.
	RenewLease(ctx context.Context, token string, extension time.Duration) (*Lease, error)

	// GetPoolStats returns a point-in-time snapshot of pool counters.
	GetPoolStats(ctx context.Context) PoolStats

	// Start initialises background goroutines. Must be called before any
	// consumer calls.
	Start(ctx context.Context) error

	// Stop drains in-flight work and releases resources. Blocks until done or
	// ctx expires.
	Stop(ctx context.Context) error
}

// AcquireRequest is the input to PoolManager.AcquireSandbox.
type AcquireRequest struct {
	ConsumerID  string
	SandboxType string
	// LeaseTTL overrides the default lease duration. Zero means use default.
	LeaseTTL time.Duration
	Metadata map[string]string
}
