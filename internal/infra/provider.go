// Package infra re-exports the infrastructure provider interface from the
// domain layer and provides a circuit-breaker-wrapped decorator so that
// callers automatically get failure isolation without needing to wire it
// themselves.
package infra

import (
	"context"
	"fmt"

	"github.com/sandboxpool/sandboxpool/internal/circuitbreaker"
	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// ProtectedProvider wraps a domain.InfrastructureProvider with a circuit
// breaker. Mutating calls (Create, Delete) trip the breaker on failure;
// read-only calls (GetStatus, List, HealthCheck) also trip it but can be
// configured independently in future.
type ProtectedProvider struct {
	inner   domain.InfrastructureProvider
	breaker *circuitbreaker.Breaker
}

// NewProtectedProvider wraps inner with a circuit breaker built from cfg.
func NewProtectedProvider(
	inner domain.InfrastructureProvider,
	cfg config.CircuitBreakerConfig,
) *ProtectedProvider {
	cb := circuitbreaker.New("infra-provider", circuitbreaker.Config{
		Threshold:           cfg.Threshold,
		Timeout:             cfg.Timeout,
		MaxHalfOpenRequests: cfg.MaxHalfOpenRequests,
	})
	return &ProtectedProvider{inner: inner, breaker: cb}
}

// CreateSandbox calls the underlying provider, counting failures toward the
// circuit breaker threshold.
func (p *ProtectedProvider) CreateSandbox(
	ctx context.Context,
	req domain.CreateSandboxRequest,
) (*domain.SandboxInfo, error) {
	var info *domain.SandboxInfo
	err := p.breaker.Do(func() error {
		var e error
		info, e = p.inner.CreateSandbox(ctx, req)
		return e
	})
	if err != nil {
		if _, ok := err.(circuitbreaker.ErrOpen); ok {
			return nil, fmt.Errorf("%w: %s", domain.ErrCircuitOpen, err)
		}
		return nil, err
	}
	return info, nil
}

// DeleteSandbox calls the underlying provider with circuit-breaker protection.
func (p *ProtectedProvider) DeleteSandbox(ctx context.Context, sandboxID string) error {
	return p.breaker.Do(func() error {
		return p.inner.DeleteSandbox(ctx, sandboxID)
	})
}

// GetSandboxStatus calls the underlying provider with circuit-breaker protection.
func (p *ProtectedProvider) GetSandboxStatus(
	ctx context.Context,
	sandboxID string,
) (*domain.SandboxStatus, error) {
	var status *domain.SandboxStatus
	err := p.breaker.Do(func() error {
		var e error
		status, e = p.inner.GetSandboxStatus(ctx, sandboxID)
		return e
	})
	return status, err
}

// ListSandboxes calls the underlying provider with circuit-breaker protection.
func (p *ProtectedProvider) ListSandboxes(
	ctx context.Context,
	opts domain.ListOptions,
) ([]domain.SandboxInfo, error) {
	var infos []domain.SandboxInfo
	err := p.breaker.Do(func() error {
		var e error
		infos, e = p.inner.ListSandboxes(ctx, opts)
		return e
	})
	return infos, err
}

// WatchSandboxEvents delegates directly to the inner provider (long-running
// streaming call; circuit-breaker logic does not apply to the watch itself).
func (p *ProtectedProvider) WatchSandboxEvents(
	ctx context.Context,
) (<-chan domain.SandboxEvent, error) {
	return p.inner.WatchSandboxEvents(ctx)
}

// HealthCheck checks both the circuit state and the underlying provider.
func (p *ProtectedProvider) HealthCheck(ctx context.Context) error {
	if s := p.breaker.State(); s == circuitbreaker.StateOpen {
		return fmt.Errorf("circuit breaker is %s", s)
	}
	return p.inner.HealthCheck(ctx)
}

// CircuitState returns the current state of the underlying circuit breaker.
func (p *ProtectedProvider) CircuitState() circuitbreaker.State {
	return p.breaker.State()
}

// Ensure compile-time interface satisfaction.
var _ domain.InfrastructureProvider = (*ProtectedProvider)(nil)
