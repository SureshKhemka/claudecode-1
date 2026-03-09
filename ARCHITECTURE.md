# Sandbox Pool — Architecture

## Overview

A sandbox pool service that pre-provisions Kubernetes-hosted sandboxes so
consumers (users, agents, processes) receive a ready sandbox in **< 50 ms p99**.
The pool self-adjusts capacity so that utilisation never exceeds a configurable
high-water mark (default 80 %), maintaining at least 20 % excess headroom at all
times.

---

## Goals and Non-Goals

| Goal | Non-Goal |
|---|---|
| < 50 ms p99 sandbox hand-off | Building the K8s infrastructure API |
| Automatic scale-up on high utilisation | Sandbox internal content management |
| Graceful handling of infra failures | Multi-tenant billing / quota |
| Lease TTL enforcement (dead-consumer recovery) | Cross-region load balancing (future) |
| Single-binary, cloud-agnostic (AWS / GCP) | Persistent sandbox state |

---

## High-Level Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Consumers                                   │
│           (users / agents / CI jobs / processes)                   │
└──────────────┬──────────────────────────────────┬──────────────────┘
               │ AcquireSandbox (< 50 ms)          │ ReleaseSandbox
               ▼                                   ▼
┌──────────────────────────────────────────────────────────────────────┐
│                          HTTP / gRPC API Layer                       │
│   POST /v1/sandboxes/acquire   DELETE /v1/sandboxes/:token/release   │
│   PUT  /v1/sandboxes/:token/renew    GET /v1/pool/stats              │
└──────────────────────────────┬───────────────────────────────────────┘
                               │
               ┌───────────────▼────────────────┐
               │          Pool Manager           │
               │  (hot-path: channel dequeue)   │
               └────┬──────────────────┬────────┘
                    │                  │
         ┌──────────▼──┐   ┌──────────▼──────────────┐
         │ Ready Queue │   │  Lease Manager           │
         │ (chan *Sandbox)│  │  (token → sandbox map)  │
         │  O(1) dequeue│   │  TTL watchdog goroutine  │
         └─────────────┘   └──────────────────────────┘
                    │
         ┌──────────▼───────────────────────────────┐
         │           Worker Pool                     │
         │  ┌─────────────┐  ┌────────────────────┐ │
         │  │ Provisioner │  │ Reclamation Worker │ │
         │  │  goroutines │  │    goroutines      │ │
         │  └──────┬──────┘  └────────┬───────────┘ │
         └─────────┼──────────────────┼─────────────┘
                   │                  │
         ┌─────────▼──────────────────▼─────────────┐
         │      Infrastructure Provider              │
         │    (circuit-broken K8s API client)        │
         │                                           │
         │  CreateSandbox  DeleteSandbox  List  Watch│
         └──────────────────────────────────────────┘
                   │
         ┌─────────▼──────────────────────────────┐
         │   Kubernetes Clusters (AWS EKS / GKE)  │
         │   [managed by infrastructure team]     │
         └────────────────────────────────────────┘
```

---

## Sandbox Lifecycle State Machine

```
                      ┌─────────────┐
             create   │             │  creation failed
        ┌────────────►│ PROVISIONING│──────────────────► FAILED ──► (retry / alert)
        │             │             │
        │             └──────┬──────┘
        │                    │ ready signal from infra
        │             ┌──────▼──────┐
        │             │             │
        │    ◄─────── │    READY    │ ◄─── (new replacement added here)
        │    acquire  │  (in pool)  │
        │             └──────┬──────┘
        │                    │ AcquireSandbox
        │             ┌──────▼──────┐
        │             │             │
        │             │   LEASED    │ ── lease TTL expired ──┐
        │             │             │                        │
        │             └──────┬──────┘                        │
        │                    │ ReleaseSandbox                 │
        │             ┌──────▼──────┐◄──────────────────────┘
        │             │             │
        │             │  RECLAIMING │  (async, off hot-path)
        │             │             │
        │             └──────┬──────┘
        │                    │ reclaim complete
        │             ┌──────▼──────┐
        └─────────────│   DELETING  │  (async delete from infra)
                      │             │
                      └─────────────┘
```

---

## Critical Path — Acquire (< 50 ms budget)

```
Consumer                  Pool Manager              Ready Queue (chan)
   │                           │                          │
   │── POST /acquire ──────────►│                          │
   │                           │── dequeue() ─────────────►│  < 1 µs
   │                           │◄─ *Sandbox ───────────────│
   │                           │── atomicLease() (CAS)     │
   │                           │── (async) notify capacity │
   │◄─ 200 {lease_token} ──────│                          │
   │                     ≈ 2-5 ms (network)               │
```

**Why this is fast:**
- Ready sandboxes sit in a buffered `chan *Sandbox` — dequeue is a channel
  receive, O(1), no lock contention on the hot path.
- Lease token generation is a UUID v4 (pure CPU, < 1 µs).
- State update uses a mutex-protected map update (< 10 µs).
- No I/O on the acquire path.

**Fallback when pool is empty:**
- Request is placed in a bounded `pendingQueue` with the consumer's context
  deadline respected.
- Capacity controller is signalled immediately to provision.
- Consumer receives `ErrPoolDrained` if context expires before a sandbox
  becomes available (surfaced as HTTP 503).

---

## Release / Reclamation Path (off hot-path)

```
Consumer                Pool Manager             Reclamation Worker
   │                        │                          │
   │── DELETE /:token ──────►│                          │
   │                        │── validate token         │
   │                        │── state → RECLAIMING     │
   │◄─ 202 Accepted ────────│                          │
   │                        │── enqueue(reclaimJob) ───►│
   │                        │                          │── DeleteSandbox(infra)
   │                        │                          │── ProvisionNew(infra)
   │                        │                          │── wait READY signal
   │                        │◄─ readySandbox ──────────│
   │                        │── enqueue to readyQueue  │
```

---

## Capacity Management

```
CapacityController (runs every CapacityPollInterval, default 5s)

  stats = pool.GetStats()

  utilisation = leased / (ready + leased)

  if utilisation >= HighWaterMark (default 0.80):
      target = ceil(leased / (1 - ExcessCapacity))   // e.g. 100 leased → target 125
      provisionN = target - (ready + leased + provisioning)
      if provisionN > 0: scale up

  if ready > MaxExcess AND leased/total < LowWaterMark (default 0.20):
      deprovisionN = ready - MaxExcess
      scale down (optional, prevents cost runaway)
```

Feature flag `capacity.highWaterMark` (float, 0–1) controls the scale-up
threshold and can be changed at runtime without restart.

---

## Failure Modes & Mitigations

| Failure | Detection | Mitigation |
|---|---|---|
| Infra API timeout / error | Circuit breaker (5 failures → open, 30s half-open) | Retry with exp backoff on create; alert on repeated failure; serve from existing pool |
| Consumer crash (lease not returned) | Lease TTL watchdog (default 15 min) | Watchdog goroutine reclaims expired leases automatically |
| Pool fully drained | `len(readyQueue) == 0` | Pending-request queue; immediate scale-up signal; 503 with Retry-After if ctx expires |
| Provisioning storm (thundering herd) | Provisioner semaphore | Max-concurrent-provisions cap (default: min(10, targetN)) |
| Sandbox stuck in PROVISIONING | Provision deadline (default 5 min) | Watchdog marks as FAILED, triggers replacement |
| Partial infra delete failure | Idempotent delete + orphan reconciler | Periodic reconciliation sweep compares store vs infra state |
| Pod in RUNNING but unhealthy | Health probe on sandbox endpoint | Health-check goroutine; failed probes mark sandbox FAILED and trigger replacement |
| Single pool node crash | State in external store (Redis) | Surviving nodes reconcile state on startup; in-memory readyQueue rebuilt from store |
| Memory pressure | readyQueue is bounded (MaxPoolSize) | Backpressure prevents unbounded provisioning |
| Metrics / observability gap | Structured logs + metrics at every state transition | OpenTelemetry-compatible metrics interface |

---

## Package Structure

```
sandbox-pool/
├── cmd/server/main.go               # entry point, wiring
├── internal/
│   ├── config/config.go             # typed config + feature flags
│   ├── domain/types.go              # core types, interfaces (no deps)
│   ├── circuitbreaker/breaker.go    # generic circuit breaker
│   ├── store/
│   │   └── memory/store.go          # in-memory SandboxStore (single node)
│   ├── infra/
│   │   ├── provider.go              # InfrastructureProvider interface
│   │   └── mock/provider.go         # Simulated provider (dev/test)
│   ├── pool/
│   │   ├── manager.go               # PoolManager implementation
│   │   ├── capacity.go              # CapacityController
│   │   └── worker.go                # Provisioner + Reclaimer worker pools
│   ├── lease/
│   │   └── manager.go               # lease token store + TTL watchdog
│   └── api/
│       ├── server.go                # HTTP server wiring
│       ├── handler.go               # HTTP handlers
│       └── middleware.go            # request-id, logging, recover
└── pkg/
    └── metrics/metrics.go           # metrics interface + noop impl
```

---

## Deployment Notes

### AWS (EKS)
- Run as a `Deployment` with `minReplicas: 2` for HA.
- Use Redis ElastiCache for the `SandboxStore` in multi-replica setups.
- IAM role for sandbox namespace access via IRSA.
- ALB ingress with HTTP/2 for the API.

### GCP (GKE)
- Run as a `Deployment` in Autopilot or Standard mode.
- Use Memorystore (Redis) for the `SandboxStore`.
- Workload Identity for K8s API access.
- Cloud Load Balancing with gRPC-Web support.

### Single-node (dev/test)
- In-memory store is sufficient.
- Mock `InfrastructureProvider` simulates realistic latency and failures.

---

## Configuration Reference

All values are overridable via environment variables or a YAML config file.

| Key | Default | Description |
|---|---|---|
| `pool.minSize` | 5 | Minimum ready sandboxes |
| `pool.maxSize` | 500 | Hard cap on total sandboxes |
| `pool.highWaterMark` | 0.80 | Utilisation threshold that triggers scale-up |
| `pool.excessCapacityRatio` | 0.20 | Target free headroom as fraction of total |
| `pool.leaseTTL` | 15m | Max duration a sandbox can be held before forced reclaim |
| `pool.provisionTimeout` | 5m | Max time to wait for a sandbox to become READY |
| `pool.capacityPollInterval` | 5s | How often the capacity controller runs |
| `pool.maxConcurrentProvisions` | 10 | Parallelism cap for provisioning goroutines |
| `pool.maxConcurrentReclaims` | 20 | Parallelism cap for reclamation goroutines |
| `pool.maxPendingRequests` | 1000 | Bounded queue for waiting consumers |
| `circuitbreaker.threshold` | 5 | Consecutive failures before opening |
| `circuitbreaker.timeout` | 30s | Half-open retry window |
| `api.port` | 8080 | HTTP listen port |
| `api.readTimeout` | 5s | HTTP server read timeout |
| `api.writeTimeout` | 10s | HTTP server write timeout |
