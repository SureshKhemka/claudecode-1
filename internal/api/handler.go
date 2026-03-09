package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/sandboxpool/sandboxpool/internal/domain"
)

// Handler holds the dependencies needed by HTTP handlers.
type Handler struct {
	pool domain.PoolManager
	log  *slog.Logger
}

// NewHandler constructs a Handler.
func NewHandler(pool domain.PoolManager, log *slog.Logger) *Handler {
	return &Handler{pool: pool, log: log}
}

// ---------------------------------------------------------------------------
// POST /v1/sandboxes/acquire
// ---------------------------------------------------------------------------

type acquireRequest struct {
	ConsumerID  string `json:"consumer_id"`
	SandboxType string `json:"sandbox_type"`
	LeaseTTL    string `json:"lease_ttl"` // e.g. "15m", "1h"
}

type acquireResponse struct {
	Token      string    `json:"token"`
	SandboxID  string    `json:"sandbox_id"`
	Endpoint   string    `json:"endpoint"`
	ConsumerID string    `json:"consumer_id"`
	ExpiresAt  time.Time `json:"expires_at"`
	IssuedAt   time.Time `json:"issued_at"`
}

// AcquireSandbox handles POST /v1/sandboxes/acquire.
func (h *Handler) AcquireSandbox(w http.ResponseWriter, r *http.Request) {
	var body acquireRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if body.ConsumerID == "" {
		writeError(w, http.StatusBadRequest, "consumer_id is required")
		return
	}

	var ttl time.Duration
	if body.LeaseTTL != "" {
		var err error
		ttl, err = time.ParseDuration(body.LeaseTTL)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid lease_ttl: "+err.Error())
			return
		}
	}

	lease, err := h.pool.AcquireSandbox(r.Context(), domain.AcquireRequest{
		ConsumerID:  body.ConsumerID,
		SandboxType: body.SandboxType,
		LeaseTTL:    ttl,
	})
	if err != nil {
		h.handlePoolError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, acquireResponse{
		Token:      lease.Token,
		SandboxID:  lease.SandboxID,
		Endpoint:   lease.Endpoint,
		ConsumerID: lease.ConsumerID,
		ExpiresAt:  lease.ExpiresAt,
		IssuedAt:   lease.IssuedAt,
	})
}

// ---------------------------------------------------------------------------
// DELETE /v1/sandboxes/{token}/release
// ---------------------------------------------------------------------------

type releaseResponse struct {
	Status string `json:"status"`
}

// ReleaseSandbox handles DELETE /v1/sandboxes/{token}/release.
func (h *Handler) ReleaseSandbox(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")
	if token == "" {
		token = tokenFromPath(r.URL.Path, "release")
	}
	if token == "" {
		writeError(w, http.StatusBadRequest, "missing lease token in path")
		return
	}

	if err := h.pool.ReleaseSandbox(r.Context(), token); err != nil {
		h.handlePoolError(w, err)
		return
	}

	writeJSON(w, http.StatusAccepted, releaseResponse{Status: "reclaiming"})
}

// ---------------------------------------------------------------------------
// PUT /v1/sandboxes/{token}/renew
// ---------------------------------------------------------------------------

type renewRequest struct {
	Extension string `json:"extension"` // e.g. "30m"
}

type renewResponse struct {
	Token     string    `json:"token"`
	ExpiresAt time.Time `json:"expires_at"`
}

// RenewLease handles PUT /v1/sandboxes/{token}/renew.
func (h *Handler) RenewLease(w http.ResponseWriter, r *http.Request) {
	token := r.PathValue("token")
	if token == "" {
		token = tokenFromPath(r.URL.Path, "renew")
	}
	if token == "" {
		writeError(w, http.StatusBadRequest, "missing lease token in path")
		return
	}

	var body renewRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
		return
	}
	if body.Extension == "" {
		writeError(w, http.StatusBadRequest, "extension is required")
		return
	}
	ext, err := time.ParseDuration(body.Extension)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid extension: "+err.Error())
		return
	}

	updated, err := h.pool.RenewLease(r.Context(), token, ext)
	if err != nil {
		h.handlePoolError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, renewResponse{
		Token:     updated.Token,
		ExpiresAt: updated.ExpiresAt,
	})
}

// ---------------------------------------------------------------------------
// GET /v1/pool/stats
// ---------------------------------------------------------------------------

type statsResponse struct {
	Total          int     `json:"total"`
	Ready          int     `json:"ready"`
	Leased         int     `json:"leased"`
	Provisioning   int     `json:"provisioning"`
	Reclaiming     int     `json:"reclaiming"`
	Failed         int     `json:"failed"`
	UtilizationPct float64 `json:"utilization_pct"`
	PendingQueue   int     `json:"pending_queue"`
}

// GetPoolStats handles GET /v1/pool/stats.
func (h *Handler) GetPoolStats(w http.ResponseWriter, r *http.Request) {
	stats := h.pool.GetPoolStats(r.Context())
	writeJSON(w, http.StatusOK, statsResponse{
		Total:          stats.Total,
		Ready:          stats.Ready,
		Leased:         stats.Leased,
		Provisioning:   stats.Provisioning,
		Reclaiming:     stats.Reclaiming,
		Failed:         stats.Failed,
		UtilizationPct: stats.UtilizationPct,
		PendingQueue:   stats.PendingQueue,
	})
}

// ---------------------------------------------------------------------------
// GET /healthz
// ---------------------------------------------------------------------------

// Healthz handles GET /healthz — used by load-balancer health checks.
func (h *Handler) Healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func (h *Handler) handlePoolError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrPoolDrained):
		w.Header().Set("Retry-After", "5")
		writeError(w, http.StatusServiceUnavailable, "no sandbox available; retry later")
	case errors.Is(err, domain.ErrLeaseNotFound):
		writeError(w, http.StatusNotFound, "lease token not found")
	case errors.Is(err, domain.ErrLeaseExpired):
		writeError(w, http.StatusGone, "lease has expired")
	case errors.Is(err, domain.ErrPendingQueueFull):
		w.Header().Set("Retry-After", "2")
		writeError(w, http.StatusTooManyRequests, "pending request queue full; retry later")
	case errors.Is(err, domain.ErrCircuitOpen):
		writeError(w, http.StatusServiceUnavailable, "infrastructure unavailable; retry later")
	default:
		h.log.Error("pool operation failed", "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

type errorResponse struct {
	Error string `json:"error"`
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, errorResponse{Error: msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// tokenFromPath extracts the lease token from paths like:
//
//	/v1/sandboxes/{token}/release
//	/v1/sandboxes/{token}/renew
func tokenFromPath(path, suffix string) string {
	// Trim trailing slash for robustness.
	path = strings.TrimSuffix(path, "/")
	// Remove the trailing "/suffix".
	path = strings.TrimSuffix(path, "/"+suffix)
	// The last segment is the token.
	idx := strings.LastIndex(path, "/")
	if idx < 0 {
		return ""
	}
	return path[idx+1:]
}
