// Package circuitbreaker provides a generic three-state circuit breaker
// (Closed → Open → Half-Open) safe for concurrent use.
//
// States:
//
//	Closed    — requests pass through; failures are counted.
//	Open      — requests are rejected immediately with ErrOpen; the breaker
//	            re-enters Half-Open after Timeout.
//	Half-Open — up to MaxHalfOpenRequests are let through as probes. A
//	            single success closes the breaker; a single failure re-opens it.
package circuitbreaker

import (
	"fmt"
	"sync"
	"time"
)

// State is the enumerated breaker state.
type State int

const (
	StateClosed   State = iota // normal operation
	StateOpen                  // rejecting all requests
	StateHalfOpen              // probing recovery
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// ErrOpen is returned when the circuit is open.
type ErrOpen struct {
	RetryAfter time.Duration
}

func (e ErrOpen) Error() string {
	return fmt.Sprintf("circuit breaker open; retry after %s", e.RetryAfter.Round(time.Second))
}

// Breaker is a concurrent-safe circuit breaker.
type Breaker struct {
	mu sync.Mutex

	name                string
	threshold           int           // consecutive failures to open
	timeout             time.Duration // open → half-open delay
	maxHalfOpenRequests int           // concurrent probes in half-open

	state            State
	consecutiveFails int
	openedAt         time.Time
	halfOpenInflight int

	// Hooks for observability; may be nil.
	OnStateChange func(name string, from, to State)
}

// Config holds Breaker construction parameters.
type Config struct {
	Threshold           int
	Timeout             time.Duration
	MaxHalfOpenRequests int
}

// New creates a Breaker with the given configuration.
func New(name string, cfg Config) *Breaker {
	if cfg.Threshold <= 0 {
		cfg.Threshold = 5
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 30 * time.Second
	}
	if cfg.MaxHalfOpenRequests <= 0 {
		cfg.MaxHalfOpenRequests = 1
	}
	return &Breaker{
		name:                name,
		threshold:           cfg.Threshold,
		timeout:             cfg.Timeout,
		maxHalfOpenRequests: cfg.MaxHalfOpenRequests,
		state:               StateClosed,
	}
}

// Allow returns nil if the request should proceed, or ErrOpen if it should be
// rejected. The caller MUST call RecordSuccess or RecordFailure after the
// protected call completes.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return nil

	case StateOpen:
		if time.Since(b.openedAt) < b.timeout {
			remaining := b.timeout - time.Since(b.openedAt)
			return ErrOpen{RetryAfter: remaining}
		}
		// Transition to half-open.
		b.transition(StateHalfOpen)
		b.halfOpenInflight = 1
		return nil

	case StateHalfOpen:
		if b.halfOpenInflight >= b.maxHalfOpenRequests {
			return ErrOpen{RetryAfter: b.timeout}
		}
		b.halfOpenInflight++
		return nil
	}

	return nil
}

// RecordSuccess records a successful call. In half-open, this closes the circuit.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.consecutiveFails = 0
	case StateHalfOpen:
		b.halfOpenInflight--
		if b.halfOpenInflight <= 0 {
			b.transition(StateClosed)
		}
	}
}

// RecordFailure records a failed call. It may open the circuit.
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.consecutiveFails++
		if b.consecutiveFails >= b.threshold {
			b.transition(StateOpen)
		}
	case StateHalfOpen:
		b.halfOpenInflight--
		// Any failure in half-open re-opens the circuit.
		b.transition(StateOpen)
	}
}

// State returns the current circuit state (for metrics/health checks).
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Do is a convenience wrapper that calls Allow, runs fn, and records the result.
func (b *Breaker) Do(fn func() error) error {
	if err := b.Allow(); err != nil {
		return err
	}
	err := fn()
	if err != nil {
		b.RecordFailure()
	} else {
		b.RecordSuccess()
	}
	return err
}

// transition moves the breaker into newState and fires the optional hook.
// Caller must hold b.mu.
func (b *Breaker) transition(newState State) {
	from := b.state
	b.state = newState

	switch newState {
	case StateClosed:
		b.consecutiveFails = 0
		b.halfOpenInflight = 0
	case StateOpen:
		b.openedAt = time.Now()
		b.consecutiveFails = 0
		b.halfOpenInflight = 0
	case StateHalfOpen:
		b.halfOpenInflight = 0
	}

	if b.OnStateChange != nil && from != newState {
		go b.OnStateChange(b.name, from, newState)
	}
}
