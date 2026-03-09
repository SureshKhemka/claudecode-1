// Package pool implements the sandbox pool manager.
//
// Design overview:
//
//	The hot path (AcquireSandbox) dequeues from a buffered channel of ready
//	sandboxes and is designed to complete in < 1 ms of internal processing
//	(< 50 ms including network RTT to the caller).
//
//	All slow operations (provisioning, deletion, reconciliation) are processed
//	by separate worker pools and never block the acquire path.
//
//	State transitions are serialised through the SandboxStore's CAS
//	(UpdateState) so that concurrent managers operating against the same store
//	(Redis, etc.) cannot double-lease the same sandbox.
package pool

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
	"github.com/sandboxpool/sandboxpool/internal/lease"
	"github.com/sandboxpool/sandboxpool/pkg/metrics"
)

// pendingRequest is a consumer waiting for a sandbox when the pool is empty.
type pendingRequest struct {
	req    domain.AcquireRequest
	respCh chan acquireResult
}

type acquireResult struct {
	lease *domain.Lease
	err   error
}

// Manager is the concrete implementation of domain.PoolManager.
type Manager struct {
	cfg      config.PoolConfig
	infra    domain.InfrastructureProvider
	store    domain.SandboxStore
	metrics  metrics.Recorder
	log      *slog.Logger

	// readyQueue is the hot-path channel.  Ready sandboxes sit here waiting
	// for a consumer.  Dequeue is O(1) with no lock.
	readyQueue chan *domain.Sandbox

	// pendingQueue holds consumers waiting for a sandbox when the pool is dry.
	// Bounded to prevent memory exhaustion.
	pendingQueue chan pendingRequest

	// leaseMgr manages token issuance and TTL tracking.
	leaseMgr *lease.Manager

	// capacity controller evaluates pool stats and drives scaling.
	capacity *CapacityController

	// provisioner handles async sandbox creation.
	provisioner *WorkerPool

	// reclaimer handles async sandbox deletion + replacement.
	reclaimer *WorkerPool

	// totalCount tracks total sandboxes (all states) for stats.
	// Uses atomic for lock-free reads.
	totalCount   int64
	readyCount   int64
	leasedCount  int64
	failedCount  int64
	provCount    int64 // currently provisioning

	// stopOnce ensures Stop logic runs exactly once.
	stopOnce  sync.Once
	rootCtx   context.Context
	rootCancel context.CancelFunc
	wg         sync.WaitGroup
}

// New constructs a Manager.  Call Start before serving requests.
func New(
	cfg config.PoolConfig,
	infra domain.InfrastructureProvider,
	store domain.SandboxStore,
	rec metrics.Recorder,
	log *slog.Logger,
) *Manager {
	m := &Manager{
		cfg:     cfg,
		infra:   infra,
		store:   store,
		metrics: rec,
		log:     log,
	}

	m.readyQueue = make(chan *domain.Sandbox, cfg.MaxSize)
	m.pendingQueue = make(chan pendingRequest, cfg.MaxPendingRequests)

	// Provisioner: MaxConcurrentProvisions workers, queue depth = MaxSize.
	m.provisioner = NewWorkerPool("provisioner", cfg.MaxConcurrentProvisions, cfg.MaxSize)

	// Reclaimer: MaxConcurrentReclaims workers, queue depth = MaxSize.
	m.reclaimer = NewWorkerPool("reclaimer", cfg.MaxConcurrentReclaims, cfg.MaxSize)

	// Lease manager: calls m.handleLeaseExpiry when a lease TTL fires.
	m.leaseMgr = lease.New(cfg.LeaseTTL, cfg.MaxLeaseTTL, func(entry lease.Entry) {
		m.handleLeaseExpiry(entry)
	})

	// Capacity controller: callbacks into provisioner / reclaimer.
	m.capacity = NewCapacityController(cfg, rec, log, m.scaleUp, m.scaleDown)

	return m
}

// ---------------------------------------------------------------------------
// Lifecycle
// ---------------------------------------------------------------------------

// Start initialises background goroutines and pre-provisions the minimum pool.
func (m *Manager) Start(ctx context.Context) error {
	m.rootCtx, m.rootCancel = context.WithCancel(ctx)

	m.provisioner.Start(m.rootCtx)
	m.reclaimer.Start(m.rootCtx)
	m.leaseMgr.Start(m.rootCtx)

	// Reconcile: reload any READY sandboxes from the store (restart safety).
	if err := m.reconcileFromStore(m.rootCtx); err != nil {
		m.log.Warn("startup reconciliation had errors", "err", err)
	}

	// Ensure minimum pool size.
	stats := m.poolStats()
	needed := m.cfg.MinSize - stats.Ready
	if needed > 0 {
		m.log.Info("pre-provisioning pool", "count", needed)
		m.scaleUp(m.rootCtx, needed)
	}

	// Background: dispatch pending requests as sandboxes become ready.
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.dispatchPendingLoop(m.rootCtx)
	}()

	// Background: capacity controller.
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.capacity.Start(m.rootCtx, func() domain.PoolStats { return m.poolStats() })
	}()

	// Background: sandbox readiness watcher (infra events → readyQueue).
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.watchInfraEvents(m.rootCtx)
	}()

	// Background: health checker for READY sandboxes.
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.healthCheckLoop(m.rootCtx)
	}()

	m.log.Info("sandbox pool started",
		"minSize", m.cfg.MinSize,
		"maxSize", m.cfg.MaxSize,
		"highWaterMark", m.cfg.HighWaterMark,
	)
	return nil
}

// Stop drains in-flight work and shuts down all background goroutines.
func (m *Manager) Stop(ctx context.Context) error {
	m.stopOnce.Do(func() {
		m.log.Info("sandbox pool stopping")
		m.rootCancel()

		// Stop worker pools (they drain their queues first).
		m.provisioner.Stop()
		m.reclaimer.Stop()
		m.leaseMgr.Stop()

		// Wait for background goroutines.
		done := make(chan struct{})
		go func() { m.wg.Wait(); close(done) }()
		select {
		case <-done:
			m.log.Info("sandbox pool stopped cleanly")
		case <-ctx.Done():
			m.log.Warn("sandbox pool stop timed out; some goroutines may still be running")
		}
	})
	return nil
}

// ---------------------------------------------------------------------------
// Primary API
// ---------------------------------------------------------------------------

// AcquireSandbox dequeues a ready sandbox. Hot path: targets < 1 ms of pool
// overhead.
func (m *Manager) AcquireSandbox(ctx context.Context, req domain.AcquireRequest) (*domain.Lease, error) {
	start := time.Now()
	defer func() {
		m.metrics.ObserveDuration(metrics.MetricAcquireLatency, time.Since(start))
	}()

	// Fast path: try to dequeue without blocking.
	select {
	case sandbox := <-m.readyQueue:
		l, err := m.activateLease(ctx, sandbox, req)
		if err != nil {
			// Put it back (best-effort) and return the error.
			select {
			case m.readyQueue <- sandbox:
			default:
			}
			return nil, err
		}
		// Trigger async capacity evaluation after each acquire.
		go m.capacity.Evaluate(m.rootCtx, m.poolStats())
		m.metrics.IncCounter(metrics.MetricSandboxAcquired, "type", req.SandboxType)
		return l, nil

	default:
		// Pool is empty; enqueue the request and signal scale-up.
	}

	m.log.Warn("pool empty; queuing acquire request", "consumerID", req.ConsumerID)
	m.metrics.IncCounter(metrics.MetricAcquireTimeout)

	// Trigger immediate provisioning.
	go m.capacity.Evaluate(m.rootCtx, m.poolStats())

	// Slow path: queue the request and wait.
	respCh := make(chan acquireResult, 1)
	pending := pendingRequest{req: req, respCh: respCh}

	select {
	case m.pendingQueue <- pending:
	default:
		return nil, domain.ErrPendingQueueFull
	}

	select {
	case result := <-respCh:
		if result.err != nil {
			return nil, result.err
		}
		m.metrics.IncCounter(metrics.MetricSandboxAcquired, "type", req.SandboxType, "path", "slow")
		return result.lease, nil
	case <-ctx.Done():
		return nil, domain.ErrPoolDrained
	}
}

// ReleaseSandbox validates the lease token, transitions the sandbox to
// RECLAIMING, and enqueues async reclamation.  Returns immediately (202).
func (m *Manager) ReleaseSandbox(ctx context.Context, token string) error {
	entry, err := m.leaseMgr.Revoke(token)
	if err != nil {
		return err
	}

	sandbox, err := m.store.Get(ctx, entry.SandboxID)
	if err != nil {
		return fmt.Errorf("release: load sandbox %s: %w", entry.SandboxID, err)
	}

	if err := m.store.UpdateState(ctx, sandbox.ID, sandbox.Version, domain.StateReclaiming, nil); err != nil {
		return fmt.Errorf("release: transition to RECLAIMING: %w", err)
	}
	atomic.AddInt64(&m.leasedCount, -1)

	m.log.Debug("sandbox released; queuing reclamation", "sandboxID", sandbox.ID)
	m.metrics.IncCounter(metrics.MetricSandboxReleased)

	m.enqueueReclaim(sandbox)
	return nil
}

// RenewLease extends the lease TTL.
func (m *Manager) RenewLease(_ context.Context, token string, extension time.Duration) (*domain.Lease, error) {
	return m.leaseMgr.Renew(token, extension)
}

// GetPoolStats returns a point-in-time snapshot.
func (m *Manager) GetPoolStats(_ context.Context) domain.PoolStats {
	return m.poolStats()
}

// ---------------------------------------------------------------------------
// Internal: lease activation
// ---------------------------------------------------------------------------

// activateLease transitions a sandbox from READY → LEASED and issues a token.
// The lease token is generated first so it can be stored in a single CAS update.
func (m *Manager) activateLease(
	ctx context.Context,
	sandbox *domain.Sandbox,
	req domain.AcquireRequest,
) (*domain.Lease, error) {
	now := time.Now()
	ttl := req.LeaseTTL
	if ttl <= 0 {
		ttl = m.cfg.LeaseTTL
	}
	if ttl > m.cfg.MaxLeaseTTL {
		ttl = m.cfg.MaxLeaseTTL
	}
	expiry := now.Add(ttl)
	token := uuid.New().String()

	err := m.store.UpdateState(ctx, sandbox.ID, sandbox.Version, domain.StateLeased, func(s *domain.Sandbox) {
		s.LeasedAt = &now
		s.LeaseExpiry = &expiry
		s.LeaseToken = token
		s.ConsumerID = req.ConsumerID
	})
	if err != nil {
		return nil, fmt.Errorf("activateLease: CAS failed: %w", err)
	}

	atomic.AddInt64(&m.readyCount, -1)
	atomic.AddInt64(&m.leasedCount, 1)

	// Register the lease in the TTL watchdog using the same token.
	// We bypass the manager's UUID generation by constructing the Lease directly
	// and storing it via a thin helper that accepts an external token.
	l := &domain.Lease{
		Token:      token,
		SandboxID:  sandbox.ID,
		Endpoint:   sandbox.Endpoint,
		ConsumerID: req.ConsumerID,
		IssuedAt:   now,
		ExpiresAt:  expiry,
	}
	m.leaseMgr.StoreExternal(l)

	m.log.Debug("sandbox leased", "sandboxID", sandbox.ID, "consumerID", req.ConsumerID)
	return l, nil
}

// ---------------------------------------------------------------------------
// Internal: provisioning
// ---------------------------------------------------------------------------

// scaleUp provisions delta new sandboxes via the provisioner worker pool.
func (m *Manager) scaleUp(ctx context.Context, delta int) {
	for i := 0; i < delta; i++ {
		m.provisioner.Submit(func(ctx context.Context) {
			m.provisionOne(ctx)
		})
	}
}

// provisionOne creates a single sandbox through the infra API and waits for it
// to become READY by polling GetSandboxStatus.
func (m *Manager) provisionOne(ctx context.Context) {
	atomic.AddInt64(&m.provCount, 1)
	atomic.AddInt64(&m.totalCount, 1)
	start := time.Now()

	defer func() {
		atomic.AddInt64(&m.provCount, -1)
		m.metrics.ObserveDuration(metrics.MetricProvisionLatency, time.Since(start))
	}()

	req := domain.CreateSandboxRequest{
		RequestID:   uuid.New().String(),
		Region:      m.cfg.DefaultRegion,
		SandboxType: m.cfg.SandboxType,
		Resources: domain.ResourceSpec{
			CPUMillicores: m.cfg.DefaultCPUMillicores,
			MemoryMB:      m.cfg.DefaultMemoryMB,
			StorageGB:     m.cfg.DefaultStorageGB,
		},
		Labels:  map[string]string{"managed-by": "sandbox-pool"},
		Timeout: 30 * time.Second,
	}

	info, err := m.infra.CreateSandbox(ctx, req)
	if err != nil {
		m.log.Error("failed to create sandbox", "err", err)
		m.metrics.IncCounter(metrics.MetricSandboxFailed)
		atomic.AddInt64(&m.totalCount, -1)
		atomic.AddInt64(&m.failedCount, 1)
		return
	}

	// Persist the sandbox record immediately.
	sandbox := &domain.Sandbox{
		ID:          info.ID,
		State:       domain.StateProvisioning,
		SandboxType: m.cfg.SandboxType,
		Region:      info.Region,
		Zone:        info.Zone,
		Endpoint:    info.Endpoint,
		CreatedAt:   time.Now(),
		Metadata:    info.Labels,
	}
	if err := m.store.Save(ctx, sandbox); err != nil {
		m.log.Error("failed to save sandbox to store", "sandboxID", info.ID, "err", err)
		atomic.AddInt64(&m.totalCount, -1)
		return
	}

	// Poll until RUNNING or timeout.
	if err := m.waitUntilReady(ctx, info.ID); err != nil {
		m.log.Error("sandbox did not become ready", "sandboxID", info.ID, "err", err)
		m.markFailed(ctx, info.ID, err.Error())
		return
	}

	// Transition to READY and enqueue.
	s, err := m.store.Get(ctx, info.ID)
	if err != nil {
		m.log.Error("sandbox ready but not in store", "sandboxID", info.ID)
		return
	}

	now := time.Now()
	if err := m.store.UpdateState(ctx, s.ID, s.Version, domain.StateReady, func(s *domain.Sandbox) {
		s.ReadyAt = &now
		// Refresh endpoint in case it changed during startup.
		if st, err2 := m.infra.GetSandboxStatus(ctx, s.ID); err2 == nil && st.Endpoint != "" {
			s.Endpoint = st.Endpoint
		}
	}); err != nil {
		m.log.Error("failed to mark sandbox READY", "sandboxID", s.ID, "err", err)
		return
	}

	// Re-fetch to get the latest endpoint and version.
	s, err = m.store.Get(ctx, info.ID)
	if err != nil {
		return
	}

	atomic.AddInt64(&m.readyCount, 1)
	m.metrics.IncCounter(metrics.MetricSandboxProvisioned)
	m.log.Info("sandbox ready", "sandboxID", s.ID, "elapsed", time.Since(start))

	// Enqueue to the ready channel.
	select {
	case m.readyQueue <- s:
	default:
		// Pool is full; mark for scale-down instead.
		m.log.Warn("readyQueue full; sandbox will wait for dispatch", "sandboxID", s.ID)
		// Still safe: it's READY in the store; reconciler will re-enqueue.
	}
}

// waitUntilReady polls GetSandboxStatus until InfraStateRunning or timeout.
func (m *Manager) waitUntilReady(ctx context.Context, sandboxID string) error {
	deadline := time.Now().Add(m.cfg.ProvisionTimeout)
	pollCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()

	backoff := 500 * time.Millisecond
	for {
		status, err := m.infra.GetSandboxStatus(pollCtx, sandboxID)
		if err != nil {
			return fmt.Errorf("GetSandboxStatus: %w", err)
		}
		switch status.State {
		case domain.InfraStateRunning:
			return nil
		case domain.InfraStateFailed:
			return fmt.Errorf("infra reported FAILED: %s", status.Message)
		}

		select {
		case <-time.After(backoff):
			if backoff < 10*time.Second {
				backoff *= 2
			}
		case <-pollCtx.Done():
			return domain.ErrProvisionTimeout
		}
	}
}

// markFailed sets a sandbox to StateFailed in the store.
func (m *Manager) markFailed(ctx context.Context, sandboxID, reason string) {
	s, err := m.store.Get(ctx, sandboxID)
	if err != nil {
		return
	}
	_ = m.store.UpdateState(ctx, s.ID, s.Version, domain.StateFailed, func(s *domain.Sandbox) {
		s.FailReason = reason
	})
	atomic.AddInt64(&m.totalCount, -1)
	atomic.AddInt64(&m.failedCount, 1)
	m.metrics.IncCounter(metrics.MetricSandboxFailed)
}

// ---------------------------------------------------------------------------
// Internal: reclamation
// ---------------------------------------------------------------------------

// enqueueReclaim submits a reclamation job for the given sandbox.
func (m *Manager) enqueueReclaim(sandbox *domain.Sandbox) {
	submitted := m.reclaimer.Submit(func(ctx context.Context) {
		m.reclaimOne(ctx, sandbox.ID)
	})
	if !submitted {
		// Queue full: run synchronously in a new goroutine with best-effort.
		m.log.Warn("reclaim queue full; running inline", "sandboxID", sandbox.ID)
		go m.reclaimOne(m.rootCtx, sandbox.ID)
	}
}

// reclaimOne deletes the dirty sandbox from the infra and provisions a fresh
// replacement.
func (m *Manager) reclaimOne(ctx context.Context, sandboxID string) {
	start := time.Now()
	defer func() { m.metrics.ObserveDuration(metrics.MetricReclaimLatency, time.Since(start)) }()

	m.log.Debug("reclaiming sandbox", "sandboxID", sandboxID)

	// Transition to DELETING.
	s, err := m.store.Get(ctx, sandboxID)
	if err != nil {
		m.log.Error("reclaim: sandbox not in store", "sandboxID", sandboxID, "err", err)
		return
	}
	if err := m.store.UpdateState(ctx, s.ID, s.Version, domain.StateDeleting, nil); err != nil {
		m.log.Error("reclaim: transition to DELETING failed", "sandboxID", sandboxID, "err", err)
		return
	}

	// Delete from infra.
	deleteCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := m.infra.DeleteSandbox(deleteCtx, sandboxID); err != nil {
		m.log.Error("reclaim: infra delete failed", "sandboxID", sandboxID, "err", err)
		// Mark failed rather than leaking the record.
		_ = m.store.UpdateState(ctx, sandboxID, s.Version+1, domain.StateFailed, func(s *domain.Sandbox) {
			s.FailReason = "delete failed: " + err.Error()
		})
		atomic.AddInt64(&m.failedCount, 1)
		return
	}

	// Remove from store.
	if err := m.store.Delete(ctx, sandboxID); err != nil {
		m.log.Warn("reclaim: store delete failed (non-fatal)", "sandboxID", sandboxID, "err", err)
	}
	atomic.AddInt64(&m.totalCount, -1)
	m.metrics.IncCounter(metrics.MetricSandboxDeleted)
	m.log.Debug("sandbox deleted", "sandboxID", sandboxID)

	// Provision a replacement.
	m.provisionOne(ctx)
}

// ---------------------------------------------------------------------------
// Internal: expired lease handling
// ---------------------------------------------------------------------------

// handleLeaseExpiry is called by the lease manager's TTL watchdog.
func (m *Manager) handleLeaseExpiry(entry lease.Entry) {
	m.log.Warn("lease expired; force-reclaiming sandbox",
		"token", entry.Lease.Token,
		"sandboxID", entry.SandboxID,
		"consumerID", entry.Lease.ConsumerID,
	)
	m.metrics.IncCounter(metrics.MetricLeaseExpired)

	ctx, cancel := context.WithTimeout(m.rootCtx, 30*time.Second)
	defer cancel()

	sandbox, err := m.store.Get(ctx, entry.SandboxID)
	if err != nil {
		m.log.Error("lease expiry: sandbox not found", "sandboxID", entry.SandboxID)
		return
	}
	if sandbox.State != domain.StateLeased {
		// Already released by consumer; nothing to do.
		return
	}
	if err := m.store.UpdateState(ctx, sandbox.ID, sandbox.Version, domain.StateReclaiming, nil); err != nil {
		m.log.Error("lease expiry: transition to RECLAIMING failed", "err", err)
		return
	}
	atomic.AddInt64(&m.leasedCount, -1)

	m.enqueueReclaim(sandbox)
}

// ---------------------------------------------------------------------------
// Internal: event watcher
// ---------------------------------------------------------------------------

// watchInfraEvents subscribes to infra events and updates sandbox states
// accordingly.  This provides a push-based alternative to polling.
func (m *Manager) watchInfraEvents(ctx context.Context) {
	events, err := m.infra.WatchSandboxEvents(ctx)
	if err != nil {
		m.log.Error("failed to start infra event watcher", "err", err)
		return
	}
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			m.handleInfraEvent(ctx, ev)
		case <-ctx.Done():
			return
		}
	}
}

func (m *Manager) handleInfraEvent(ctx context.Context, ev domain.SandboxEvent) {
	switch ev.EventType {
	case domain.EventFailed:
		m.log.Warn("infra reported sandbox failure", "sandboxID", ev.SandboxID, "msg", ev.Message)
		m.markFailed(ctx, ev.SandboxID, ev.Message)
		// Provision a replacement.
		m.provisioner.Submit(func(ctx context.Context) { m.provisionOne(ctx) })
	}
}

// ---------------------------------------------------------------------------
// Internal: dispatch pending requests
// ---------------------------------------------------------------------------

// dispatchPendingLoop drains the pendingQueue by matching waiting consumers
// to newly ready sandboxes.  It processes one pending request at a time,
// blocking until a sandbox becomes available or the pool is shut down.
func (m *Manager) dispatchPendingLoop(ctx context.Context) {
	for {
		select {
		case pending := <-m.pendingQueue:
			// Block until a sandbox is ready or ctx expires.
			select {
			case sandbox := <-m.readyQueue:
				l, err := m.activateLease(ctx, sandbox, pending.req)
				pending.respCh <- acquireResult{lease: l, err: err}
			case <-ctx.Done():
				pending.respCh <- acquireResult{err: domain.ErrPoolDrained}
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Internal: health checking
// ---------------------------------------------------------------------------

// healthCheckLoop periodically probes READY sandboxes.
func (m *Manager) healthCheckLoop(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.HealthCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.runHealthChecks(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (m *Manager) runHealthChecks(ctx context.Context) {
	sandboxes, err := m.store.List(ctx, domain.SandboxFilter{States: []domain.SandboxState{domain.StateReady}})
	if err != nil {
		m.log.Error("health check: list failed", "err", err)
		return
	}
	for _, s := range sandboxes {
		status, err := m.infra.GetSandboxStatus(ctx, s.ID)
		if err != nil || status.State == domain.InfraStateFailed || status.State == domain.InfraStateUnknown {
			m.log.Warn("health check failed; replacing sandbox", "sandboxID", s.ID)
			// Remove from ready queue (best-effort drain of the channel).
			m.drainFromReadyQueue(s.ID)
			m.markFailed(ctx, s.ID, "failed health check")
			m.provisioner.Submit(func(ctx context.Context) { m.provisionOne(ctx) })
		}
	}
}

// drainFromReadyQueue removes a specific sandbox from the readyQueue channel.
// It re-enqueues all other sandboxes it dequeues.
func (m *Manager) drainFromReadyQueue(sandboxID string) {
	var requeue []*domain.Sandbox
	drained := false
	for {
		select {
		case s := <-m.readyQueue:
			if s.ID == sandboxID {
				drained = true
			} else {
				requeue = append(requeue, s)
			}
		default:
			goto done
		}
	}
done:
	for _, s := range requeue {
		select {
		case m.readyQueue <- s:
		default:
		}
	}
	if drained {
		atomic.AddInt64(&m.readyCount, -1)
	}
}

// ---------------------------------------------------------------------------
// Internal: reconciliation
// ---------------------------------------------------------------------------

// reconcileFromStore rebuilds the in-memory ready queue from the store on
// startup (important after a crash or restart).
func (m *Manager) reconcileFromStore(ctx context.Context) error {
	sandboxes, err := m.store.List(ctx, domain.SandboxFilter{States: []domain.SandboxState{domain.StateReady}})
	if err != nil {
		return err
	}
	for _, s := range sandboxes {
		cp := s
		select {
		case m.readyQueue <- cp:
			atomic.AddInt64(&m.readyCount, 1)
			atomic.AddInt64(&m.totalCount, 1)
		default:
			// Queue full; sandbox remains in store for next reconcile.
		}
	}

	// Also count leased and failed sandboxes for accurate stats.
	leased, _ := m.store.List(ctx, domain.SandboxFilter{States: []domain.SandboxState{domain.StateLeased}})
	atomic.StoreInt64(&m.leasedCount, int64(len(leased)))

	failed, _ := m.store.List(ctx, domain.SandboxFilter{States: []domain.SandboxState{domain.StateFailed}})
	atomic.StoreInt64(&m.failedCount, int64(len(failed)))

	atomic.AddInt64(&m.totalCount, int64(len(leased)))

	m.log.Info("reconcile complete",
		"ready", len(sandboxes),
		"leased", len(leased),
		"failed", len(failed),
	)
	return nil
}

// ---------------------------------------------------------------------------
// Internal: stats
// ---------------------------------------------------------------------------

func (m *Manager) poolStats() domain.PoolStats {
	ready := int(atomic.LoadInt64(&m.readyCount))
	leased := int(atomic.LoadInt64(&m.leasedCount))
	prov := int(atomic.LoadInt64(&m.provCount))
	failed := int(atomic.LoadInt64(&m.failedCount))
	total := int(atomic.LoadInt64(&m.totalCount))

	active := ready + leased
	var util float64
	if active > 0 {
		util = float64(leased) / float64(active)
	}

	return domain.PoolStats{
		Total:          total,
		Ready:          ready,
		Leased:         leased,
		Provisioning:   prov,
		Failed:         failed,
		UtilizationPct: util,
		PendingQueue:   len(m.pendingQueue),
	}
}

// ---------------------------------------------------------------------------
// Internal: scale-down
// ---------------------------------------------------------------------------

// scaleDown retires up to delta READY sandboxes from the pool.
func (m *Manager) scaleDown(ctx context.Context, delta int) {
	for i := 0; i < delta; i++ {
		select {
		case s := <-m.readyQueue:
			atomic.AddInt64(&m.readyCount, -1)
			m.reclaimer.Submit(func(ctx context.Context) {
				m.reclaimOne(ctx, s.ID)
			})
		default:
			return // no more ready sandboxes
		}
	}
}

// Ensure Manager implements the interface at compile time.
var _ domain.PoolManager = (*Manager)(nil)
