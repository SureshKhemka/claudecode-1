// Package config provides typed configuration and runtime-changeable feature
// flags for the sandbox pool service.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config is the root configuration object. All fields have safe defaults so
// that the service can run with zero configuration for development.
type Config struct {
	Pool           PoolConfig
	CircuitBreaker CircuitBreakerConfig
	API            APIConfig
	Infra          InfraConfig
	Log            LogConfig
}

// PoolConfig governs pool sizing and lease behaviour.
type PoolConfig struct {
	// MinSize is the minimum number of ready sandboxes the pool maintains at
	// all times, regardless of demand.
	MinSize int

	// MaxSize is the hard ceiling on total sandboxes (ready + leased +
	// provisioning). Prevents runaway cost.
	MaxSize int

	// HighWaterMark is the utilisation fraction (leased / active) at which
	// the capacity controller triggers a scale-up. Configurable at runtime.
	HighWaterMark float64

	// ExcessCapacityRatio is the target fraction of free (ready) sandboxes
	// relative to total active. The controller provisions until:
	//   ready / (ready + leased) >= ExcessCapacityRatio
	ExcessCapacityRatio float64

	// LeaseTTL is the default maximum duration a consumer may hold a sandbox
	// before the pool reclaims it forcibly.
	LeaseTTL time.Duration

	// MaxLeaseTTL caps the TTL a consumer may request via AcquireRequest.LeaseTTL.
	MaxLeaseTTL time.Duration

	// ProvisionTimeout is how long the provisioner waits for a sandbox to
	// transition from PROVISIONING to READY before marking it FAILED.
	ProvisionTimeout time.Duration

	// CapacityPollInterval is how frequently the capacity controller evaluates
	// pool stats and issues scaling decisions.
	CapacityPollInterval time.Duration

	// HealthCheckInterval is how often ready sandboxes are probed.
	HealthCheckInterval time.Duration

	// MaxConcurrentProvisions limits parallel sandbox creation calls to the
	// infra API, preventing thundering-herd on the K8s API server.
	MaxConcurrentProvisions int

	// MaxConcurrentReclaims limits parallel reclamation workers.
	MaxConcurrentReclaims int

	// MaxPendingRequests is the maximum number of AcquireSandbox calls that
	// can queue while the pool is empty.
	MaxPendingRequests int

	// SandboxType is the default sandbox type sent to the infra API if the
	// consumer does not specify one.
	SandboxType string

	// DefaultRegion is the region used if no region preference is provided.
	DefaultRegion string

	// DefaultResources are the compute resources requested per sandbox.
	DefaultCPUMillicores int
	DefaultMemoryMB      int
	DefaultStorageGB     int
}

// CircuitBreakerConfig controls the circuit breaker wrapping the infra provider.
type CircuitBreakerConfig struct {
	// Threshold is the number of consecutive failures before the circuit opens.
	Threshold int

	// Timeout is how long the circuit stays open before entering half-open.
	Timeout time.Duration

	// MaxHalfOpenRequests is the number of probe requests allowed in half-open.
	MaxHalfOpenRequests int
}

// APIConfig controls the HTTP server.
type APIConfig struct {
	Port         int
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
	// AdminToken, if set, requires this Bearer token on /v1/pool/* admin
	// endpoints.
	AdminToken string
}

// InfraConfig holds provider-level settings.
type InfraConfig struct {
	// Provider selects the implementation: "mock" | "kubernetes"
	Provider string

	// Mock controls the simulated provider (development / testing).
	Mock MockInfraConfig
}

// MockInfraConfig parameterises the mock infrastructure provider.
type MockInfraConfig struct {
	// ProvisionDelay simulates the time a real K8s pod takes to start.
	ProvisionDelay time.Duration

	// DeleteDelay simulates the time to tear down a sandbox.
	DeleteDelay time.Duration

	// FailureRate is the fraction of CreateSandbox calls that fail (0–1).
	FailureRate float64
}

// LogConfig selects structured logging settings.
type LogConfig struct {
	// Level: "debug" | "info" | "warn" | "error"
	Level string
	// Format: "json" | "text"
	Format string
}

// Default returns a Config with production-safe defaults.
func Default() Config {
	return Config{
		Pool: PoolConfig{
			MinSize:                 5,
			MaxSize:                 500,
			HighWaterMark:           0.80,
			ExcessCapacityRatio:     0.20,
			LeaseTTL:                15 * time.Minute,
			MaxLeaseTTL:             2 * time.Hour,
			ProvisionTimeout:        5 * time.Minute,
			CapacityPollInterval:    5 * time.Second,
			HealthCheckInterval:     30 * time.Second,
			MaxConcurrentProvisions: 10,
			MaxConcurrentReclaims:   20,
			MaxPendingRequests:      1000,
			SandboxType:             "default",
			DefaultRegion:           "us-east-1",
			DefaultCPUMillicores:    1000,
			DefaultMemoryMB:         1024,
			DefaultStorageGB:        10,
		},
		CircuitBreaker: CircuitBreakerConfig{
			Threshold:           5,
			Timeout:             30 * time.Second,
			MaxHalfOpenRequests: 2,
		},
		API: APIConfig{
			Port:         8080,
			ReadTimeout:  5 * time.Second,
			WriteTimeout: 10 * time.Second,
			IdleTimeout:  120 * time.Second,
		},
		Infra: InfraConfig{
			Provider: "mock",
			Mock: MockInfraConfig{
				ProvisionDelay: 2 * time.Second,
				DeleteDelay:    500 * time.Millisecond,
				FailureRate:    0.0,
			},
		},
		Log: LogConfig{
			Level:  "info",
			Format: "json",
		},
	}
}

// FromEnv overrides defaults with environment variables. Unknown variables
// are silently ignored; invalid values return an error.
func FromEnv(base Config) (Config, error) {
	c := base

	if v := os.Getenv("POOL_MIN_SIZE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return c, fmt.Errorf("POOL_MIN_SIZE: %w", err)
		}
		c.Pool.MinSize = n
	}
	if v := os.Getenv("POOL_MAX_SIZE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return c, fmt.Errorf("POOL_MAX_SIZE: %w", err)
		}
		c.Pool.MaxSize = n
	}
	if v := os.Getenv("POOL_HIGH_WATER_MARK"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 || f >= 1 {
			return c, fmt.Errorf("POOL_HIGH_WATER_MARK must be a float in (0,1): got %q", v)
		}
		c.Pool.HighWaterMark = f
	}
	if v := os.Getenv("POOL_EXCESS_CAPACITY_RATIO"); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f <= 0 || f >= 1 {
			return c, fmt.Errorf("POOL_EXCESS_CAPACITY_RATIO must be a float in (0,1): got %q", v)
		}
		c.Pool.ExcessCapacityRatio = f
	}
	if v := os.Getenv("POOL_LEASE_TTL"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return c, fmt.Errorf("POOL_LEASE_TTL: %w", err)
		}
		c.Pool.LeaseTTL = d
	}
	if v := os.Getenv("INFRA_PROVIDER"); v != "" {
		c.Infra.Provider = v
	}
	if v := os.Getenv("API_PORT"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return c, fmt.Errorf("API_PORT: %w", err)
		}
		c.API.Port = n
	}
	if v := os.Getenv("API_ADMIN_TOKEN"); v != "" {
		c.API.AdminToken = v
	}
	if v := os.Getenv("LOG_LEVEL"); v != "" {
		c.Log.Level = v
	}

	return c, nil
}

// Validate returns an error if the configuration is internally inconsistent.
func (c Config) Validate() error {
	p := c.Pool
	if p.MinSize < 0 {
		return fmt.Errorf("pool.minSize must be >= 0")
	}
	if p.MaxSize < p.MinSize {
		return fmt.Errorf("pool.maxSize (%d) must be >= pool.minSize (%d)", p.MaxSize, p.MinSize)
	}
	if p.HighWaterMark <= 0 || p.HighWaterMark >= 1 {
		return fmt.Errorf("pool.highWaterMark must be in (0,1), got %.2f", p.HighWaterMark)
	}
	if p.ExcessCapacityRatio <= 0 || p.ExcessCapacityRatio >= 1 {
		return fmt.Errorf("pool.excessCapacityRatio must be in (0,1), got %.2f", p.ExcessCapacityRatio)
	}
	if p.LeaseTTL <= 0 {
		return fmt.Errorf("pool.leaseTTL must be positive")
	}
	if p.MaxConcurrentProvisions <= 0 {
		return fmt.Errorf("pool.maxConcurrentProvisions must be positive")
	}
	if p.MaxConcurrentReclaims <= 0 {
		return fmt.Errorf("pool.maxConcurrentReclaims must be positive")
	}
	if c.CircuitBreaker.Threshold <= 0 {
		return fmt.Errorf("circuitbreaker.threshold must be positive")
	}
	if c.API.Port <= 0 || c.API.Port > 65535 {
		return fmt.Errorf("api.port must be in [1,65535]")
	}
	return nil
}
