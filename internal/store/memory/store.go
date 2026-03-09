// Package memory provides an in-memory implementation of domain.SandboxStore.
//
// It is suitable for single-node deployments. For multi-replica deployments,
// replace with a Redis-backed store that implements the same interface.
//
// Concurrency: all exported methods are safe for concurrent use.
package memory

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// Store is a mutex-protected in-memory SandboxStore.
type Store struct {
	mu      sync.RWMutex
	records map[string]*domain.Sandbox
}

// New returns an initialised in-memory Store.
func New() *Store {
	return &Store{
		records: make(map[string]*domain.Sandbox),
	}
}

// Save creates or fully replaces a sandbox record.
// If sandbox.Version == 0, it is treated as a new record and assigned version 1.
func (s *Store) Save(_ context.Context, sandbox *domain.Sandbox) error {
	if sandbox == nil {
		return fmt.Errorf("store.Save: sandbox must not be nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	cp := s.clone(sandbox)
	if cp.Version == 0 {
		cp.Version = 1
	}
	s.records[cp.ID] = cp
	return nil
}

// Get retrieves a sandbox by ID. Returns domain.ErrSandboxNotFound if absent.
func (s *Store) Get(_ context.Context, id string) (*domain.Sandbox, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rec, ok := s.records[id]
	if !ok {
		return nil, domain.ErrSandboxNotFound
	}
	return s.clone(rec), nil
}

// List returns sandboxes matching the filter. The returned slice is safe to
// modify; it contains deep copies.
func (s *Store) List(_ context.Context, filter domain.SandboxFilter) ([]*domain.Sandbox, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	stateSet := make(map[domain.SandboxState]struct{}, len(filter.States))
	for _, st := range filter.States {
		stateSet[st] = struct{}{}
	}

	var result []*domain.Sandbox
	for _, rec := range s.records {
		if len(stateSet) > 0 {
			if _, ok := stateSet[rec.State]; !ok {
				continue
			}
		}
		if filter.Region != "" && rec.Region != filter.Region {
			continue
		}
		result = append(result, s.clone(rec))
	}
	return result, nil
}

// Delete removes a sandbox record. Returns nil if the record does not exist
// (idempotent).
func (s *Store) Delete(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.records, id)
	return nil
}

// UpdateState performs a compare-and-swap state transition.
//
// It:
//  1. Loads the record identified by id.
//  2. Verifies record.Version == expectedVersion (returns ErrVersionConflict
//     on mismatch).
//  3. Sets record.State = newState.
//  4. Calls mutate(record) so the caller can set additional fields atomically.
//  5. Increments Version and persists.
//
// The mutate callback is called while the write lock is held; it must not
// call back into the store.
func (s *Store) UpdateState(
	_ context.Context,
	id string,
	expectedVersion int64,
	newState domain.SandboxState,
	mutate func(*domain.Sandbox),
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	rec, ok := s.records[id]
	if !ok {
		return domain.ErrSandboxNotFound
	}
	if rec.Version != expectedVersion {
		return fmt.Errorf("%w: id=%s expected=%d actual=%d",
			domain.ErrVersionConflict, id, expectedVersion, rec.Version)
	}

	rec.State = newState
	if mutate != nil {
		mutate(rec)
	}
	rec.Version++
	return nil
}

// Len returns the number of records in the store (useful for tests).
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records)
}

// clone returns a deep copy of a Sandbox so that callers cannot mutate store
// internals through a returned pointer.
func (s *Store) clone(src *domain.Sandbox) *domain.Sandbox {
	cp := *src // value copy of all scalar fields

	// Deep copy pointer fields
	if src.ReadyAt != nil {
		t := *src.ReadyAt
		cp.ReadyAt = &t
	}
	if src.LeasedAt != nil {
		t := *src.LeasedAt
		cp.LeasedAt = &t
	}
	if src.LeaseExpiry != nil {
		t := *src.LeaseExpiry
		cp.LeaseExpiry = &t
	}
	if src.Metadata != nil {
		cp.Metadata = make(map[string]string, len(src.Metadata))
		for k, v := range src.Metadata {
			cp.Metadata[k] = v
		}
	}
	return &cp
}

// Ensure Store satisfies the interface at compile time.
var _ domain.SandboxStore = (*Store)(nil)

// now is a variable so tests can override it.
var now = time.Now //nolint:unused
