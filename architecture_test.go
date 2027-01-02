package zmux

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

func TestAutomaticCarrierPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		m := e.client.Membership()
		p := m.SessionPolicy()
		if p.Limits.LocalCarriers != 0 {
			t.Fatal("lost automatic intent")
		}
		p.Limits.SteadyAttachments = 2
		p.Limits.JoinHeadroom = new(int)
		automatic := 2 * p.Limits.SteadyAttachments
		for _, n := range []int{0, automatic, 3, 0} {
			p.Revision++
			p.Limits.LocalCarriers = n
			if err := m.SetSessionPolicy(p); err != nil {
				t.Fatal(err)
			}
			p = m.SessionPolicy()
			v, err := capacityOf(e.client)
			want := n
			if want == 0 {
				want = automatic
			}
			if err != nil || p.Limits.LocalCarriers != n || v.Limits.LocalCarriers != want {
				t.Fatal(p, v, err)
			}
		}
	})
}

func TestConcurrentPolicyCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		m := e.client.Membership()
		done := make(chan error, 2)
		initial := m.SessionPolicy()
		for _, verdict := range []JoinVerdict{JoinPermit, JoinDeny} {
			p := initial
			p.Revision++
			p.Limits.LocalCarriers = int(verdict) + 1
			p.AuthorizeJoin = func(context.Context, JoinAuthorization) (JoinVerdict, error) { return verdict, nil }
			go func() { done <- m.SetSessionPolicy(p) }()
		}
		a, b := <-done, <-done
		if a != nil {
			a, b = b, a
		}
		if a != nil || !errors.Is(b, ErrSessionPolicyConflict) {
			t.Fatal(a, b)
		}
		p := m.SessionPolicy()
		verdict, err := p.AuthorizeJoin(t.Context(), JoinAuthorization{})
		if err != nil || p.Limits.LocalCarriers != int(verdict)+1 {
			t.Fatal("partial policy commit")
		}
	})
}

type pendingCredentialPipe struct {
	entryProbe
	ready chan struct{}
}

func (p *pendingCredentialPipe) HandshakeComplete() <-chan struct{} { return p.ready }

func TestBorrowedCredentialPipe(t *testing.T) {
	p := &pendingCredentialPipe{ready: make(chan struct{})}
	cred := new(entryProbe)
	if err := PresentPipe(t.Context(), PipeIO{W: p}, cred); !errors.Is(err, ErrHandshakeFailed) || cred.calls.Load() != 0 || p.closes.Load() != 0 {
		t.Fatalf("pending presentation: %v", err)
	}
	close(p.ready)
	if err := PresentPipe(t.Context(), PipeIO{W: p}, cred); err != nil || cred.calls.Load() != 1 || p.closes.Load() != 0 {
		t.Fatalf("completed presentation: %v", err)
	}
}

func TestInboundBudgetOwner(t *testing.T) {
	b := new(MemoryBudget)
	cfg := &Config{MemoryBudget: b}
	if _, err := NewListener(&ListenerConfig{Config: cfg}); !errors.Is(err, ErrInvalidConfig) || b.b != nil {
		t.Fatal(err)
	}
	l := mustNewListener(&ListenerConfig{OfferConfig: func(context.Context, *OfferRequest) *Config { return cfg }, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) { return cfg, nil }})
	defer func() { _ = l.Close() }()
	bp := &bootstrap{l: l, owner: newAttachment(nil, false)}
	if err := bp.selectOffer(t.Context(), nil); !errors.Is(err, ErrInvalidConfig) || b.b != nil {
		t.Fatal(err)
	}
	if _, err := l.sessionConfig(t.Context(), CarrierIdentity{}, bp); !errors.Is(err, ErrInvalidConfig) || b.b != nil {
		t.Fatal(err)
	}
}

func TestGroupedConfigDiagnostics(t *testing.T) {
	for path, cfg := range map[string]Config{
		"Config.Datagram.ReceiveBytes":   {Datagram: DatagramConfig{ReceiveBytes: -7}},
		"Config.Multipath.LocalCarriers": {Multipath: MultipathConfig{LocalCarriers: -7}},
		"Config.Scheduling.SpreadChunk":  {Scheduling: Scheduling{SpreadChunk: -7}},
	} {
		_, err := cfg.coreSettings(core.RoleInitiator, core.RoleInitiator)
		if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), path+"=-7") || !strings.Contains(err.Error(), "use ") {
			t.Fatal(path, err)
		}
	}
}

func TestPublicCoreValues(t *testing.T) {
	for _, x := range []Directions{Send, Receive, Both} {
		if x.String() != core.Directions(x).String() {
			t.Fatal(x)
		}
	}
	for x := PipeHealthAbsent; x <= PipeHealthEnded; x++ {
		if x.String() != core.HealthState(x).String() {
			t.Fatal(x)
		}
	}
	for x := PipeHealthReason(0); x <= PipeHealthTopologyExcluded; x++ {
		if x.String() != core.HealthReason(x).String() {
			t.Fatal(x)
		}
	}
	for x := PipeHealthProofNone; x <= PipeHealthProofRecord; x++ {
		if x.String() != core.HealthProof(x).String() {
			t.Fatal(x)
		}
	}
	for _, reason := range []DatagramDropReason{DatagramDropDeadline, DatagramDropNoNativePath, DatagramDropNoEligiblePath, DatagramDropLimiter, DatagramDropQueueOverflow, DatagramDropSequenceExhausted, DatagramDropFlowClosed, DatagramDropCoDel, DatagramDropTooLarge, DatagramDropMemory, DatagramDropCarrier, DatagramDropNotNegotiated} {
		cause := core.DatagramDroppedError{Reason: core.DatagramDropReason(reason)}
		err := apiErr(cause)
		got, ok := errors.AsType[DatagramDroppedError](err)
		if !ok || got.Reason != reason || !errors.Is(err, DatagramDroppedError{Reason: reason}) || err.Error() != cause.Error() {
			t.Fatal(reason, err)
		}
	}
	d := DatagramDrops{NoNativePath: 1, NoEligiblePath: 2, QueueOverflow: 3, Limiter: 4, CoDel: 5, Expiry: 6, SequenceExhausted: 7, FlowClosed: 8, TooLarge: 9, Memory: 10, Carrier: 11, NotNegotiated: 12}
	c := CapsuleDrops{QueueOverflow: 1, Deadline: 2, FlowClosed: 3, NoEligiblePath: 4}
	id := NewCarrierID()
	coreDrops, coreCapsules, coreID := core.DatagramDrops(d), core.CapsuleDrops(c), carrierstats.CarrierID(id)
	if DatagramDrops(coreDrops) != d || CapsuleDrops(coreCapsules) != c || CarrierID(coreID) != id || MemberID(core.MemberID(17)) != 17 {
		t.Fatal("public conversion")
	}
	for _, src := range []CarrierSource{CarrierSourceUnknown, CarrierSourceLinuxTCPInfo, CarrierSourceDarwinTCPConnectionInfo, CarrierSourceWindowsSIOTCPInfo, CarrierSourceQUICGo} {
		internal := carrierstats.Source(src)
		if CarrierSource(internal) != src {
			t.Fatal(src)
		}
	}
}

func TestCarrierBoundaryCause(t *testing.T) {
	cause := errors.New("carrier unavailable")
	if err := carrierIOError(cause); !errors.Is(err, ErrCarrierIO) || !errors.Is(err, cause) {
		t.Fatal(err)
	}
	err := sessionErr(&core.SessionError{Kind: core.CloseHandshakeFailed, Cause: cause})
	if !errors.Is(err, ErrHandshakeFailed) || !errors.Is(err, cause) {
		t.Fatal(err)
	}
}

func TestListenerCollectsAcceptedFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		ctx := t.Context()
		nc, err := e.dial(ctx)
		if err != nil {
			t.Fatal(err)
		}
		second, err := Start(ctx, NetPipe(nc), RoleClient, bubbleConfig())
		if err != nil {
			t.Fatal(err)
		}
		defer second.Abort(0, "")
		server, err := e.lst.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer server.Abort(0, "")
		// An unfinished send holds each child in graceful shutdown.
		open := func(c *Conn) *SendStream {
			st, err := c.OpenUni(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return st
		}
		defer open(e.server).Reset(1)
		defer open(server).Reset(1)
		done := make(chan error, 1)
		go func() { done <- e.lst.Shutdown(ctx, 0, "") }()
		<-e.lst.drain
		if err := e.client.CloseWithError(37, "refused"); err != nil {
			t.Fatal(err)
		}
		_ = e.server.Wait()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("left second session behind: %v", err)
		default:
		}
		if err := second.CloseWithError(38, "refused"); err != nil {
			t.Fatal(err)
		}
		err = <-done
		if app, ok := errors.AsType[*ApplicationError](err); !ok || !app.Remote || app.ErrorCode != 37 || !errors.Is(err, ErrDrainIncomplete) {
			t.Fatalf("first failure: %v", err)
		}
		_ = server.Wait()
	})
}

func TestDrainOutcomeValues(t *testing.T) {
	for public, internal := range map[DrainOutcome]core.DrainOutcome{
		DrainPending: core.DrainPending, DrainHandedOff: core.DrainHandedOff,
		DrainIncomplete: core.DrainIncomplete, DrainUnknown: core.DrainUnknown,
	} {
		if core.DrainOutcome(public) != internal {
			t.Errorf("public outcome %d, core %d", public, internal)
		}
	}
	var pending SessionStats
	if pending.DrainOutcome != DrainPending {
		t.Error("the zero outcome is not pending")
	}
}
