// Package mock provides a simulated InfrastructureProvider for development,
// integration tests, and local runs where real Kubernetes clusters are not
// available.
//
// The mock:
//   - Simulates realistic provisioning and deletion latency.
//   - Supports a configurable failure rate so failure-mode paths can be tested.
//   - Emits SandboxEvents on the watch channel.
//   - Is safe for concurrent use.
package mock

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// Provider is the mock InfrastructureProvider.
type Provider struct {
	cfg config.MockInfraConfig

	mu        sync.RWMutex
	sandboxes map[string]*domain.SandboxInfo

	// eventCh is fanned out to all active Watch subscribers.
	subsMu       sync.Mutex
	subscribers  []chan domain.SandboxEvent
}

// New creates a mock provider with the given configuration.
func New(cfg config.MockInfraConfig) *Provider {
	return &Provider{
		cfg:       cfg,
		sandboxes: make(map[string]*domain.SandboxInfo),
	}
}

// CreateSandbox simulates a K8s pod creation.
// It returns immediately with an STARTING sandbox, then asynchronously
// transitions it to RUNNING (or FAILED based on FailureRate) and emits events.
func (p *Provider) CreateSandbox(
	ctx context.Context,
	req domain.CreateSandboxRequest,
) (*domain.SandboxInfo, error) {
	// Simulate API call latency (small fraction of provision time).
	select {
	case <-time.After(20 * time.Millisecond):
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	// Simulate random API failures.
	if p.cfg.FailureRate > 0 && rand.Float64() < p.cfg.FailureRate {
		return nil, fmt.Errorf("mock: simulated CreateSandbox failure (requestID=%s)", req.RequestID)
	}

	id := "sbx-" + uuid.New().String()[:8]
	info := &domain.SandboxInfo{
		ID:       id,
		Endpoint: fmt.Sprintf("https://%s.sandbox.internal:443", id),
		Region:   req.Region,
		Zone:     req.Zone,
		State:    domain.InfraStateStarting,
		Labels:   req.Labels,
	}

	p.mu.Lock()
	p.sandboxes[id] = info
	p.mu.Unlock()

	p.emit(domain.SandboxEvent{
		SandboxID: id,
		EventType: domain.EventCreated,
		State:     domain.InfraStateStarting,
		Timestamp: time.Now(),
	})

	// Simulate async startup — fires in the background.
	go p.simulateStartup(id, p.cfg.ProvisionDelay)

	return info, nil
}

// simulateStartup transitions the sandbox from STARTING to RUNNING after delay.
func (p *Provider) simulateStartup(id string, delay time.Duration) {
	time.Sleep(delay)

	p.mu.Lock()
	info, ok := p.sandboxes[id]
	if !ok {
		p.mu.Unlock()
		return
	}
	info.State = domain.InfraStateRunning
	p.mu.Unlock()

	p.emit(domain.SandboxEvent{
		SandboxID: id,
		EventType: domain.EventRunning,
		State:     domain.InfraStateRunning,
		Timestamp: time.Now(),
	})
}

// DeleteSandbox simulates pod deletion.
func (p *Provider) DeleteSandbox(ctx context.Context, sandboxID string) error {
	select {
	case <-time.After(p.cfg.DeleteDelay):
	case <-ctx.Done():
		return ctx.Err()
	}

	p.mu.Lock()
	delete(p.sandboxes, sandboxID)
	p.mu.Unlock()

	p.emit(domain.SandboxEvent{
		SandboxID: sandboxID,
		EventType: domain.EventDeleted,
		State:     domain.InfraStateStopped,
		Timestamp: time.Now(),
	})
	return nil
}

// GetSandboxStatus returns the current status of a sandbox.
func (p *Provider) GetSandboxStatus(_ context.Context, sandboxID string) (*domain.SandboxStatus, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	info, ok := p.sandboxes[sandboxID]
	if !ok {
		return &domain.SandboxStatus{
			ID:      sandboxID,
			State:   domain.InfraStateUnknown,
			Message: "not found",
		}, nil
	}
	return &domain.SandboxStatus{
		ID:       info.ID,
		State:    info.State,
		Endpoint: info.Endpoint,
	}, nil
}

// ListSandboxes returns all known sandboxes, optionally filtered.
func (p *Provider) ListSandboxes(_ context.Context, opts domain.ListOptions) ([]domain.SandboxInfo, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	var result []domain.SandboxInfo
	for _, info := range p.sandboxes {
		if opts.Region != "" && info.Region != opts.Region {
			continue
		}
		result = append(result, *info)
		if opts.Limit > 0 && len(result) >= opts.Limit {
			break
		}
	}
	return result, nil
}

// WatchSandboxEvents returns a channel that receives all events until ctx is
// cancelled. Multiple callers can watch concurrently; each gets its own channel.
func (p *Provider) WatchSandboxEvents(ctx context.Context) (<-chan domain.SandboxEvent, error) {
	ch := make(chan domain.SandboxEvent, 64)

	p.subsMu.Lock()
	p.subscribers = append(p.subscribers, ch)
	p.subsMu.Unlock()

	go func() {
		<-ctx.Done()
		p.subsMu.Lock()
		defer p.subsMu.Unlock()
		for i, sub := range p.subscribers {
			if sub == ch {
				p.subscribers = append(p.subscribers[:i], p.subscribers[i+1:]...)
				close(ch)
				return
			}
		}
	}()

	return ch, nil
}

// HealthCheck always returns nil for the mock.
func (p *Provider) HealthCheck(_ context.Context) error {
	return nil
}

// emit sends an event to all subscribers without blocking. Events are dropped
// if a subscriber's buffer is full (mimicking real watcher back-pressure).
func (p *Provider) emit(event domain.SandboxEvent) {
	p.subsMu.Lock()
	defer p.subsMu.Unlock()
	for _, ch := range p.subscribers {
		select {
		case ch <- event:
		default:
			// subscriber is too slow; drop rather than block
		}
	}
}

// Count returns the number of sandboxes currently tracked (for testing).
func (p *Provider) Count() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.sandboxes)
}

// Ensure compile-time interface satisfaction.
var _ domain.InfrastructureProvider = (*Provider)(nil)
