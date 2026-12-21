package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// TestDirectionQualityRTTExpiry locks that a Send RTT carries its sample time
// and validity, defaults the validity to the controller's performance window, disappears
// exactly at expiry, and that Receive uses the protocol estimator independently.
func TestDirectionQualityRTTExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		sc := installTestController(t, "rtt-expiry", env, nil)
		member, err := env.client.Membership().MemberOf(0)
		if err != nil {
			t.Fatal(err)
		}
		window := sc.ctl.cache.config().performanceWindow
		c := env.client
		path := func() AttachmentQuality {
			t.Helper()
			m := sc.memberRead(t, member)
			if len(m.Paths) == 0 {
				t.Fatalf("no bootstrap path: %+v", m)
			}
			p := m.Paths[0]
			if p.Send == nil || p.Receive == nil {
				t.Fatalf("bootstrap path lacks a direction: %+v", p)
			}
			if p.Receive.RTT != nil && p.Receive.RTT.Source != QualityLocal {
				t.Fatalf("receive RTT source: %+v", p.Receive.RTT)
			}
			return p
		}
		const rtt = time.Duration(0)
		sampled := clk.Now()
		c.locked(func() { c.s.RecordProtocolRTT(0, core.Duration(rtt), c.clk.now(), 0) })
		got := path().Send.RTT
		if got == nil || got.Value != rtt || !got.At.Equal(sampled) || !got.ValidUntil.Equal(sampled.Add(window)) {
			t.Fatalf("default-expiry RTT: %+v", got)
		}
		// Back-date the sample instead of advancing the session clock, so no
		// protocol RTT sample can replace it: ValidUntil − 1 ns, then ValidUntil.
		record := func(at core.Time) *QualityMeasurement[time.Duration] {
			c.locked(func() { c.s.RecordProtocolRTT(0, core.Duration(rtt), at, 0) })
			return path().Send.RTT
		}
		if r := record(c.clk.now().Add(-core.Duration(window) + 1)); r == nil || !r.ValidUntil.Equal(clk.Now().Add(time.Nanosecond)) {
			t.Fatalf("RTT gone before its expiry: %+v", r)
		}
		if r := record(c.clk.now().Add(-core.Duration(window))); r != nil {
			t.Fatalf("RTT reported at its expiry: %+v", r)
		}
		sampled = clk.Now()
		const valid = 5 * time.Second
		c.locked(func() {
			c.s.RecordProtocolRTT(0, core.Duration(rtt), c.clk.now(), c.clk.now().Add(core.Duration(valid)))
		})
		if r := path().Send.RTT; r == nil || !r.At.Equal(sampled) || !r.ValidUntil.Equal(sampled.Add(valid)) {
			t.Fatalf("explicit-expiry RTT: %+v", r)
		}
	})
}

func TestConfiguredDirectionRTTEvidenceExpiry(t *testing.T) {
	for _, tc := range []struct {
		name             string
		current, minimum time.Duration
	}{
		{"default", 30 * time.Second, 300 * time.Second},
		{"configured", 2 * time.Second, 4 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, cc, sc := fakeConfigs(func(c *Config) {
					if tc.name == "configured" {
						c.Scheduling.RTTEvidenceValidity, c.Scheduling.MinRTTEvidenceValidity = tc.current, tc.minimum
					}
					c.Timeouts.MaxIdleTimeout = -1
					c.Scheduling.Liveness.KeepAlivePeriod = -1
					c.Scheduling.Liveness.ProbeInterval = -1
				})
				env := newMemMPEnv(t, cc, sc)
				cleanupFakeMPEnv(t, env, clk)
				control := installTestController(t, "rtt-validity", env, nil)
				member, err := env.client.Membership().MemberOf(0)
				if err != nil {
					t.Fatal(err)
				}
				advanceClock(clk, time.Nanosecond)
				c := env.client
				check := func(get func(*DirectionQuality) *QualityMeasurement[time.Duration],
					record func(uint64, core.Duration, core.Time, core.Time), validity core.Duration) {
					t.Helper()
					now := clk.Now()
					for _, before := range []core.Duration{1, 0} {
						c.locked(func() {
							at := c.clk.now().Add(-validity + before)
							record(0, core.Millisecond, at, at.Add(validity))
						})
						m := get(control.memberRead(t, member).Paths[0].Send)
						if before == 1 && (m == nil || !m.ValidUntil.Equal(now.Add(time.Nanosecond))) {
							t.Fatalf("missing sample one tick before %v: %+v", validity, m)
						}
						if before == 0 && m != nil {
							t.Fatalf("sample remained at %v: %+v", validity, m)
						}
					}
				}
				check(func(q *DirectionQuality) *QualityMeasurement[time.Duration] { return q.RTT },
					c.s.RecordProtocolRTT, c.s.Config().RTTEvidenceValidity)
				check(func(q *DirectionQuality) *QualityMeasurement[time.Duration] { return q.MinimumRTT },
					c.s.RecordMinimumRTT, c.s.Config().MinRTTEvidenceValidity)
				if want := core.Duration(tc.current); c.s.Config().RTTEvidenceValidity != want {
					t.Fatalf("current RTT validity = %v, want %v", c.s.Config().RTTEvidenceValidity, want)
				}
				if want := core.Duration(tc.minimum); c.s.Config().MinRTTEvidenceValidity != want {
					t.Fatalf("minimum RTT validity = %v, want %v", c.s.Config().MinRTTEvidenceValidity, want)
				}
			})
		})
	}
}

func TestNegativeRTTEvidenceValidity(t *testing.T) {
	for _, c := range []Config{{Scheduling: Scheduling{RTTEvidenceValidity: -1}}, {Scheduling: Scheduling{MinRTTEvidenceValidity: -1}}} {
		if _, err := c.coreConfig(core.RoleInitiator, core.RoleInitiator); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("negative RTT evidence validity: %v", err)
		}
	}
}
