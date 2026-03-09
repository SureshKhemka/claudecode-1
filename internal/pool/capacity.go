// Package pool — capacity.go
//
// CapacityController evaluates pool statistics and decides whether to scale
// the pool up or down to maintain the configured headroom.
//
// Scale-up trigger  : utilisation ≥ HighWaterMark
// Scale-down trigger: ready sandboxes > ceil(leased * excessRatio) AND
//                     utilisation < LowWaterMark  (avoids thrash)
// Hard limits       : total sandboxes always stay in [MinSize, MaxSize]
package pool

import (
	"context"
	"log/slog"
	"math"
	"time"

	"github.com/sandboxpool/sandboxpool/internal/config"
	"github.com/sandboxpool/sandboxpool/internal/domain"
	"github.com/sandboxpool/sandboxpool/pkg/metrics"
)

// CapacityController monitors pool stats and issues ScalingDecisions.
type CapacityController struct {
	cfg      config.PoolConfig
	metrics  metrics.Recorder
	log      *slog.Logger

	// onScaleUp is called when the controller decides to add sandboxes.
	// delta is the number of new sandboxes to provision.
	onScaleUp func(ctx context.Context, delta int)

	// onScaleDown is called when the controller decides to remove sandboxes.
	// delta is the number of READY sandboxes to retire (best-effort).
	onScaleDown func(ctx context.Context, delta int)
}

// NewCapacityController creates a CapacityController.
// onScaleUp and onScaleDown are callbacks into the pool manager.
func NewCapacityController(
	cfg config.PoolConfig,
	rec metrics.Recorder,
	log *slog.Logger,
	onScaleUp func(ctx context.Context, delta int),
	onScaleDown func(ctx context.Context, delta int),
) *CapacityController {
	return &CapacityController{
		cfg:         cfg,
		metrics:     rec,
		log:         log,
		onScaleUp:   onScaleUp,
		onScaleDown: onScaleDown,
	}
}

// Start runs the capacity evaluation loop until ctx is cancelled.
func (cc *CapacityController) Start(ctx context.Context, statsFunc func() domain.PoolStats) {
	ticker := time.NewTicker(cc.cfg.CapacityPollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			cc.evaluate(ctx, statsFunc())
		case <-ctx.Done():
			return
		}
	}
}

// Evaluate is exported so callers can trigger immediate evaluation outside of
// the polling ticker (e.g., immediately after a sandbox is acquired).
func (cc *CapacityController) Evaluate(ctx context.Context, stats domain.PoolStats) domain.ScalingDecision {
	decision := cc.decide(stats)
	cc.act(ctx, decision)
	return decision
}

// evaluate is the internal ticker-driven evaluation.
func (cc *CapacityController) evaluate(ctx context.Context, stats domain.PoolStats) {
	decision := cc.decide(stats)
	cc.log.Debug("capacity evaluated",
		"ready", stats.Ready,
		"leased", stats.Leased,
		"provisioning", stats.Provisioning,
		"utilisation", stats.UtilizationPct,
		"action", decision.Action,
		"delta", decision.Delta,
		"reason", decision.Reason,
	)

	cc.metrics.SetGauge(metrics.MetricPoolReady, float64(stats.Ready))
	cc.metrics.SetGauge(metrics.MetricPoolLeased, float64(stats.Leased))
	cc.metrics.SetGauge(metrics.MetricPoolProvisioning, float64(stats.Provisioning))
	cc.metrics.SetGauge(metrics.MetricUtilization, stats.UtilizationPct)

	cc.act(ctx, decision)
}

// decide computes a ScalingDecision from current pool stats.
func (cc *CapacityController) decide(stats domain.PoolStats) domain.ScalingDecision {
	active := stats.Ready + stats.Leased // "active" excludes provisioning/failed
	total := stats.Total

	// ---- Scale-up check ----
	var utilisation float64
	if active > 0 {
		utilisation = float64(stats.Leased) / float64(active)
	}

	if utilisation >= cc.cfg.HighWaterMark || stats.Ready < cc.cfg.MinSize {
		// Target: enough total so that leased / total = (1 - excessRatio)
		//         i.e. total = leased / (1 - excessRatio)
		var targetTotal int
		if stats.Leased > 0 {
			targetTotal = int(math.Ceil(float64(stats.Leased) / (1 - cc.cfg.ExcessCapacityRatio)))
		} else {
			targetTotal = cc.cfg.MinSize
		}
		if targetTotal < cc.cfg.MinSize {
			targetTotal = cc.cfg.MinSize
		}
		if targetTotal > cc.cfg.MaxSize {
			targetTotal = cc.cfg.MaxSize
		}

		// How many more do we need, accounting for in-flight provisions?
		delta := targetTotal - (total - stats.Failed)
		if delta <= 0 {
			return domain.ScalingDecision{Action: domain.NoAction, Reason: "in-flight provisions cover target"}
		}
		return domain.ScalingDecision{
			Action:     domain.ScaleUp,
			TargetSize: targetTotal,
			Delta:      delta,
			Reason:     "utilisation above high-water mark or below min pool size",
		}
	}

	// ---- Scale-down check ----
	// Only scale down if utilisation is comfortably low to avoid thrashing.
	lowWaterMark := cc.cfg.HighWaterMark / 2
	if utilisation < lowWaterMark && stats.Ready > cc.cfg.MinSize {
		// Ideal ready count: leased * excessRatio (but at least MinSize)
		idealReady := int(math.Ceil(float64(stats.Leased) * cc.cfg.ExcessCapacityRatio))
		if idealReady < cc.cfg.MinSize {
			idealReady = cc.cfg.MinSize
		}
		delta := stats.Ready - idealReady
		if delta > 0 {
			return domain.ScalingDecision{
				Action:     domain.ScaleDown,
				TargetSize: idealReady + stats.Leased,
				Delta:      -delta,
				Reason:     "utilisation below low-water mark; reducing excess",
			}
		}
	}

	return domain.ScalingDecision{Action: domain.NoAction, Reason: "pool size within bounds"}
}

// act fires the appropriate callback for a scaling decision.
func (cc *CapacityController) act(ctx context.Context, d domain.ScalingDecision) {
	switch d.Action {
	case domain.ScaleUp:
		// Cap concurrent provisions to prevent thundering herd.
		provDelta := d.Delta
		if provDelta > cc.cfg.MaxConcurrentProvisions {
			provDelta = cc.cfg.MaxConcurrentProvisions
		}
		if cc.onScaleUp != nil {
			cc.onScaleUp(ctx, provDelta)
		}
	case domain.ScaleDown:
		if cc.onScaleDown != nil {
			cc.onScaleDown(ctx, -d.Delta)
		}
	}
}
