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
	CarrierCredential             CarrierCredential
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

func compileDriverConfig(cfg *Config) *driverConfig {
	d := driverConfig{
		Accounting:                    cfg.Accounting,
		AllowRecordMode:               cfg.AllowRecordMode,
		BeforeActive:                  cfg.BeforeActive,
		BeforeActiveTimeout:           cfg.BeforeActiveTimeout,
		CarrierCredential:             cfg.CarrierCredential,
		DatagramLimiter:               cfg.DatagramLimiter,
		EnableDatagrams:               cfg.EnableDatagrams,
		JoinReport:                    cfg.JoinReport,
		Logger:                        cfg.Logger,
		RecordPolicy:                  cfg.RecordPolicy,
		ShapingPreciseTimer:           cfg.ShapingPreciseTimer,
		Tracer:                        cfg.Tracer,
		AllowConnectionWindowIncrease: cfg.AllowConnectionWindowIncrease,
		Scheduler:                     cfg.Scheduler,
	}
	// Interface and callback fields need not be comparable.
	if cfg.HandshakeTimeout == 0 && cfg.JoinTimeout == 0 && reflect.ValueOf(&d).Elem().IsZero() {
		return &defaultDriverConfig
	}
	d.handshake = cfg.handshakeTimeout()
	d.join = cfg.joinTimeout()
	compiled := d
	return &compiled
}

func (d *driverConfig) handshakeTimeout() time.Duration { return d.handshake }
func (d *driverConfig) joinTimeout() time.Duration      { return d.join }
