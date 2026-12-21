package zmux

import (
	"context"
	"log/slog"
	"reflect"
	"time"
)

// driverConfig is the immutable part of Config used after admission.
// Transport parameters and mutable session policy live in the core.
// In particular this must not retain a setup PSK or an opener's closures.
type driverConfig struct {
	Accounting                    AccountingPolicy
	AllowRecordMode               AllowRecordMode
	BeforeActive                  func(ctx context.Context, p ActivePoint) error
	BeforeActiveTimeout           time.Duration
	DatagramLimiter               DatagramLimiter
	JoinReport                    func(c *Conn, r JoinReport)
	Logger                        *slog.Logger
	RecordPolicy                  RecordPolicy
	EnableDatagrams               bool
	ShapingPreciseTimer           bool
	Tracer                        *Tracer
	AllowConnectionWindowIncrease func(delta uint64) bool
	Scheduler                     Scheduler
	handshake, join               time.Duration
}

var defaultDriverConfig = driverConfig{handshake: (*Config)(nil).handshakeTimeout(), join: (*Config)(nil).joinTimeout()}

func compileDriverConfig(cfg *Config, handshake, join time.Duration) *driverConfig {
	d := driverConfig{
		Accounting:                    cfg.Runtime.Accounting,
		AllowRecordMode:               cfg.Security.AllowRecordMode,
		BeforeActive:                  cfg.Hooks.BeforeActive,
		BeforeActiveTimeout:           cfg.Hooks.BeforeActiveTimeout,
		DatagramLimiter:               cfg.Datagram.Limiter,
		EnableDatagrams:               cfg.EnableDatagrams,
		JoinReport:                    cfg.Hooks.JoinReport,
		Logger:                        cfg.Hooks.Logger,
		RecordPolicy:                  cfg.Security.RecordPolicy,
		ShapingPreciseTimer:           cfg.Shaping.PreciseTimer,
		Tracer:                        cfg.Hooks.Tracer,
		AllowConnectionWindowIncrease: cfg.Hooks.AllowConnectionWindowIncrease,
		Scheduler:                     cfg.Scheduling.Scheduler,
	}
	// Interface and callback fields need not be comparable.
	if handshake == defaultDriverConfig.handshake && join == defaultDriverConfig.join && reflect.ValueOf(&d).Elem().IsZero() {
		return &defaultDriverConfig
	}
	d.handshake, d.join = handshake, join
	compiled := d
	return &compiled
}

func (d *driverConfig) handshakeTimeout() time.Duration { return d.handshake }
func (d *driverConfig) joinTimeout() time.Duration      { return d.join }
