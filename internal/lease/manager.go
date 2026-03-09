// Package lease manages sandbox lease tokens, their TTLs, and expired-lease
// reclamation.
//
// Design:
//   - Tokens are stored in a sync.Map for lock-free reads on the hot path.
//   - A single watchdog goroutine scans for expired leases and enqueues them
//     for reclamation. The scan period is LeaseTTL/4 (never faster than 5 s).
//   - The OnExpired callback is invoked in the watchdog goroutine; callers
//     should make it non-blocking or spawn a goroutine inside.
package lease

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// Entry holds all state for a single active lease.
type Entry struct {
	Lease     domain.Lease
	SandboxID string
}

// Manager stores active leases and runs a TTL watchdog.
type Manager struct {
	defaultTTL time.Duration
	maxTTL     time.Duration

	// leases maps token → *Entry.  sync.Map for lock-free reads.
	leases sync.Map

	// OnExpired is called by the watchdog for each expired lease. Must not block.
	OnExpired func(entry Entry)

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// New creates a Manager with the given default and maximum lease TTLs.
// OnExpired will be called for each lease that expires without being returned.
func New(defaultTTL, maxTTL time.Duration, onExpired func(Entry)) *Manager {
	return &Manager{
		defaultTTL: defaultTTL,
		maxTTL:     maxTTL,
		OnExpired:  onExpired,
		stopCh:     make(chan struct{}),
	}
}

// Start begins the TTL watchdog goroutine.
func (m *Manager) Start(_ context.Context) {
	scanInterval := m.defaultTTL / 4
	if scanInterval < 5*time.Second {
		scanInterval = 5 * time.Second
	}

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(scanInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				m.reclaimExpired()
			case <-m.stopCh:
				return
			}
		}
	}()
}

// Stop shuts down the watchdog and waits for it to exit.
func (m *Manager) Stop() {
	m.stopOnce.Do(func() { close(m.stopCh) })
	m.wg.Wait()
}

// Issue creates a new lease for sandboxID on behalf of consumerID.
// If ttl is zero the default is used; it is capped at maxTTL.
func (m *Manager) Issue(sandboxID, consumerID, endpoint string, ttl time.Duration) *domain.Lease {
	if ttl <= 0 {
		ttl = m.defaultTTL
	}
	if ttl > m.maxTTL {
		ttl = m.maxTTL
	}
	now := time.Now()
	token := uuid.New().String()
	lease := domain.Lease{
		Token:      token,
		SandboxID:  sandboxID,
		Endpoint:   endpoint,
		ConsumerID: consumerID,
		IssuedAt:   now,
		ExpiresAt:  now.Add(ttl),
	}
	m.leases.Store(token, &Entry{Lease: lease, SandboxID: sandboxID})
	return &lease
}

// Get retrieves an active lease by token.
// Returns ErrLeaseNotFound or ErrLeaseExpired as appropriate.
func (m *Manager) Get(token string) (*domain.Lease, error) {
	v, ok := m.leases.Load(token)
	if !ok {
		return nil, domain.ErrLeaseNotFound
	}
	entry := v.(*Entry)
	if time.Now().After(entry.Lease.ExpiresAt) {
		return nil, domain.ErrLeaseExpired
	}
	cp := entry.Lease
	return &cp, nil
}

// Revoke removes the lease for token. It is idempotent.
// Returns ErrLeaseNotFound if the token was never issued or already revoked.
func (m *Manager) Revoke(token string) (*Entry, error) {
	v, loaded := m.leases.LoadAndDelete(token)
	if !loaded {
		return nil, domain.ErrLeaseNotFound
	}
	return v.(*Entry), nil
}

// Renew extends the lease expiry by extension.
// The new expiry is capped at IssuedAt + maxTTL.
func (m *Manager) Renew(token string, extension time.Duration) (*domain.Lease, error) {
	v, ok := m.leases.Load(token)
	if !ok {
		return nil, domain.ErrLeaseNotFound
	}
	entry := v.(*Entry)
	if time.Now().After(entry.Lease.ExpiresAt) {
		return nil, domain.ErrLeaseExpired
	}

	newExpiry := entry.Lease.ExpiresAt.Add(extension)
	cap := entry.Lease.IssuedAt.Add(m.maxTTL)
	if newExpiry.After(cap) {
		newExpiry = cap
	}
	entry.Lease.ExpiresAt = newExpiry

	cp := entry.Lease
	return &cp, nil
}

// ActiveCount returns the number of currently stored lease entries (including
// potentially expired ones not yet reaped). Useful for metrics / tests.
func (m *Manager) ActiveCount() int {
	n := 0
	m.leases.Range(func(_, _ any) bool {
		n++
		return true
	})
	return n
}

// StoreExternal registers a lease constructed outside this manager (e.g., with
// a token already persisted in the sandbox store). The TTL watchdog will call
// OnExpired if the lease is not revoked before it expires.
func (m *Manager) StoreExternal(l *domain.Lease) {
	entry := &Entry{Lease: *l, SandboxID: l.SandboxID}
	m.leases.Store(l.Token, entry)
}

// Validate checks that token refers to a valid, non-expired lease and returns
// a descriptive error otherwise.
func (m *Manager) Validate(token string) error {
	if token == "" {
		return fmt.Errorf("lease token must not be empty")
	}
	_, err := m.Get(token)
	return err
}

// reclaimExpired is called by the watchdog to find and notify about expired
// leases.
func (m *Manager) reclaimExpired() {
	now := time.Now()
	m.leases.Range(func(key, value any) bool {
		entry := value.(*Entry)
		if now.After(entry.Lease.ExpiresAt) {
			m.leases.Delete(key)
			if m.OnExpired != nil {
				m.OnExpired(*entry)
			}
		}
		return true
	})
}
