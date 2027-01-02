package zmux

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestSessionCapacityPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		before, err := capacityOf(e.client)
		if err != nil {
			t.Fatal(err)
		}
		if before.AttachmentLimit != 12 || before.Required != Both || before.Covered != Both ||
			before.OwnAttachments != 1 || before.LocalCarriers != 1 {
			t.Fatalf("bootstrap capacity: %+v", before)
		}
		if p, ok := e.client.Pipe(0); !ok || !errors.Is(p.Close(), ErrNoDirectionCoverage) {
			t.Fatal("planned drain removed sole coverage")
		}
		lower := SessionPolicy{Revision: before.PolicyRevision + 1, Limits: CapacityLimits{
			SteadyAttachments: 2, JoinHeadroom: new(0), LocalCarriers: 1,
		}}
		changed := e.client.Membership().Changed()
		if err := e.client.Membership().SetSessionPolicy(lower); err != nil {
			t.Fatal(err)
		}
		<-changed
		after, err := capacityOf(e.client)
		if err != nil {
			t.Fatal(err)
		}
		if after.Observed <= before.Observed || after.AttachmentLimit != 2 ||
			after.PolicyRevision != lower.Revision || after.Covered != Both || *after.Limits.JoinHeadroom != 0 {
			t.Fatalf("capacity after policy update: %+v", after)
		}
		if err := e.client.Membership().SetSessionPolicy(lower); !errors.Is(err, ErrSessionPolicyConflict) {
			t.Fatalf("reusing policy revision: %v", err)
		}
		// Beyond the values the session started with, acceptor first.
		for _, c := range []*Conn{e.server, e.client} {
			p := c.Membership().SessionPolicy()
			p.Revision++
			p.Limits = CapacityLimits{SteadyAttachments: 15, JoinHeadroom: new(0)}
			if err := c.Membership().SetSessionPolicy(p); err != nil {
				t.Fatalf("raising the limit: %v", err)
			}
		}
		for range 14 {
			p, err := e.pipeDialer()(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.client.AddPipe(t.Context(), p, PipeOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		grown, err := capacityOf(e.client)
		if err != nil {
			t.Fatal(err)
		}
		if grown.AttachmentLimit != 15 || grown.OwnAttachments != 15 || grown.Limits.LocalCarriers != 30 || !grown.PeerRetryAt.IsZero() {
			t.Fatalf("grown capacity: %+v", grown)
		}
	})
}

// A refusal for the peer's own limits is reported with the time of the next
// attempt, and both its start and its end are capacity changes.
func TestCapacityReportsPeerRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scfg := mpConfig()
		scfg.Multipath.SteadyAttachments, scfg.Multipath.JoinHeadroom = 2, new(0)
		e := newMemMPEnv(t, mpConfig(), scfg)
		add := func() error {
			p, err := e.pipeDialer()(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			_, err = e.client.AddPipe(t.Context(), p, PipeOptions{})
			return err
		}
		if err := add(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		before, err := capacityOf(e.client)
		if err != nil || !before.PeerRetryAt.IsZero() {
			t.Fatalf("%+v %v", before, err)
		}
		changed := e.client.Membership().Changed()
		if err := add(); !errors.Is(err, ErrJoinRefused) {
			t.Fatalf("join beyond the peer's limit: %v", err)
		}
		<-changed
		v, err := capacityOf(e.client)
		if err != nil {
			t.Fatal(err)
		}
		if d := time.Until(v.PeerRetryAt); d <= 0 || d > time.Second {
			t.Fatalf("next attempt in %v", d)
		}
		p := e.server.Membership().SessionPolicy()
		p.Revision++
		p.Limits.SteadyAttachments = 3
		if err := e.server.Membership().SetSessionPolicy(p); err != nil {
			t.Fatal(err)
		}
		retryAt := v.PeerRetryAt
		for !v.PeerRetryAt.IsZero() {
			changed := e.client.Membership().Changed()
			if v, err = capacityOf(e.client); err != nil {
				t.Fatal(err)
			}
			if !v.PeerRetryAt.IsZero() {
				<-changed
			}
		}
		if time.Now().Before(retryAt) {
			t.Fatal("backoff ended early")
		}
		if err := add(); err != nil {
			t.Fatal(err)
		}
	})
}

type carrierCloseGate struct {
	net.Conn
	closing chan<- struct{}
	release <-chan struct{}
	armed   atomic.Bool
}

func (c *carrierCloseGate) Close() error {
	err := c.Conn.Close()
	if c.armed.CompareAndSwap(true, false) {
		close(c.closing)
		<-c.release
	}
	return err
}

func TestCapacityRetainsCarrierThroughPhysicalClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ccfg := mpConfig()
		ccfg.Multipath.LocalCarriers = 2
		e := newMemMPEnv(t, ccfg, mpConfig())
		p, err := e.pipeDialer()(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		closing, release := make(chan struct{}), make(chan struct{})
		unhold := sync.OnceFunc(func() { close(release) })
		defer unhold()
		gated := &carrierCloseGate{Conn: p.R.(net.Conn), closing: closing, release: release}
		p.R, p.W = gated, gated
		joined, err := e.client.AddPipe(t.Context(), p, PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gated.armed.Store(true)
		ended := make(chan error, 1)
		go func() { ended <- joined.Abort() }()
		<-closing
		view, err := capacityOf(e.client)
		if err != nil {
			t.Fatal(err)
		}
		if view.LocalCarriers != 2 {
			t.Fatalf("carrier released before close returned: %+v", view)
		}
		select {
		case <-joined.Done():
			t.Fatal("pipe completion was published while Close was held")
		default:
		}
		unhold()
		if err := <-ended; err != nil {
			t.Fatal(err)
		}
		<-joined.Done()
		for {
			changed := e.client.Membership().Changed()
			view, err = capacityOf(e.client)
			if err != nil {
				t.Fatal(err)
			}
			if view.LocalCarriers == 1 {
				break
			}
			<-changed
		}
	})
}

// A controller fills a target beyond the limits the session started with
// once the policies of both ends allow it, and refuses it before that.
func TestControllerGrowsPastOpeningLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Multipath.SteadyAttachments, c.Multipath.JoinHeadroom = 2, new(0)
		})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		candidate := Candidate{ID: "a", CacheKey: "a", Kind: CarrierByteStream, Layout: []AttachmentSpec{{Directions: Both}}, Opener: testMemberOpener(env)}
		ctl := newRecoveryTestController(t, ControllerOptions{Domain: t.Name(), ClockDomain: client.Runtime.ClockDomain, Candidates: []Candidate{candidate}})
		sc, err := ctl.Manage(env.client, SessionTarget{}, ManageOptions{})
		if err != nil {
			t.Fatal(err)
		}
		target := SessionTarget{Revision: 1, Groups: []GroupTarget{{ID: "g", Quotas: []MemberQuota{admissionQuota("q", 12, "a")}}}}
		if err := sc.SetTarget(target); err == nil {
			t.Fatal("target above the limit in force was accepted")
		}
		for _, c := range []*Conn{env.server, env.client} {
			p := c.Membership().SessionPolicy()
			p.Revision++
			p.Limits.SteadyAttachments = 13
			if err := c.Membership().SetSessionPolicy(p); err != nil {
				t.Fatal(err)
			}
		}
		if err := sc.SetTarget(target); err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, time.Minute)
		v, err := sc.Snapshot()
		if err != nil || v.Unfilled != 0 || v.Capacity.OwnAttachments != 13 || v.Capacity.AttachmentLimit != 13 {
			t.Fatalf("%d attachments of %d, %d unfilled, block %v, %v", v.Capacity.OwnAttachments, v.Capacity.AttachmentLimit, v.Unfilled, v.Block, err)
		}
	})
}
