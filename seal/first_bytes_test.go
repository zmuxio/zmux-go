package seal_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/paramstest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// establishParams checks the actual first record and how it reached
// the client. Replay it to Start so the complete session is exercised.
func establishParams(t *testing.T, ctx context.Context, addr string, cc *seal.ClientConfig, carried bool) (zmux.PipeIO, wire.Params) {
	t.Helper()
	nc := &readCount{Conn: dial(t, addr)}
	p, err := seal.Establish(ctx, zmux.NetPipe(nc), cc)
	if err != nil {
		t.Fatal(err)
	}
	before := nc.reads()
	m, err := p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
	if err != nil {
		zmux.ClosePipeIO(p)
		t.Fatal(err)
	}
	if (nc.reads() == before) != carried {
		t.Errorf("expected parameters in Reply %v, additional reads %d", carried, nc.reads()-before)
	}
	params := paramstest.Of(t, m.Bytes())
	return zmux.PrefixedMessagePipe(p, m, nil), params
}

// In XXhfs+psk0 the server's parameters go in message 2 (item 3), and
// the client reads them without another read of the carrier.
func TestFirstBytesInMessage2(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}}
	l, addr := listen(t, ctx, &zmux.ListenerConfig{Config: mp, WrapPipe: &f.server})
	nc := &readCount{Conn: dial(t, addr)}
	p, err := seal.Establish(ctx, zmux.NetPipe(nc), &f.client)
	if err != nil {
		t.Fatal(err)
	}
	before := nc.reads()
	// A sealed carrier gives its records as messages.
	m, err := p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
	if err != nil {
		t.Fatal(err)
	}
	if nc.reads() != before {
		t.Fatal("the parameters came after the handshake, not in message 2")
	}
	loc := paramstest.Locator(t, m.Bytes())
	// Put the record back and run the session: its Locator is known now.
	c, err := zmux.Start(ctx, zmux.PrefixedMessagePipe(p, m, nil), zmux.RoleClient, mp)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	echo(t, ctx, c, s)
	if !paramstest.Known(t, l, loc) {
		t.Fatal("the session's Locator is unknown once it started")
	}
}

// In XXhfs message 2 knows no carrier first bytes: the parameters follow at
// completion.
func TestFirstBytesAtCompletionWithoutPSK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	anonymous(f)
	mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}}
	l, addr := listen(t, ctx, &zmux.ListenerConfig{Config: mp, WrapPipe: &f.server})
	p, _ := establishParams(t, ctx, addr, &f.client, false)
	c, err := zmux.Start(ctx, p, zmux.RoleClient, mp)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	echo(t, ctx, c, s)
}

// readCount counts the reads of a connection.
type readCount struct {
	net.Conn
	mu sync.Mutex
	n  int
}

func (c *readCount) Read(b []byte) (int, error) {
	c.mu.Lock()
	c.n++
	c.mu.Unlock()
	return c.Conn.Read(b)
}

func (c *readCount) reads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// The listener's OfferConfig picks the offer configuration by the PSK
// identity and the Profile, known after message 1: the parameters in
// message 2 are the chosen configuration's, still carried at the earliest
// point, whatever the client's message 1 data is (SPEC.md Section 6.1
// rule 4).
func TestFirstBytesFollowPerPeerConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	f.server.AcceptedProfiles = []proto.Profile{proto.ProfileEstablishPSK, proto.ProfileEstablishPSKAES}
	base := zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}
	streams := map[proto.Profile]int64{proto.ProfileEstablishPSK: 7, proto.ProfileEstablishPSKAES: 8}
	l, addr := listen(t, ctx, &zmux.ListenerConfig{Config: &zmux.Config{SessionPolicy: base}, WrapPipe: &f.server,
		OfferConfig: func(_ context.Context, r *zmux.OfferRequest) *zmux.Config {
			h, ok := r.Layer.(*seal.HelloInfo)
			if !ok || !bytes.Equal(h.Handle, f.handle) {
				return &zmux.Config{SessionPolicy: base, MaxIncomingStreams: 9}
			}
			return &zmux.Config{SessionPolicy: base, MaxIncomingStreams: streams[h.Profile],
				PipeAuth: zmux.PipeAuth{PSK: []byte{1}, Exporter: true}}
		}})
	for _, profile := range []proto.Profile{proto.ProfileEstablishPSK, proto.ProfileEstablishPSKAES} {
		for _, early := range []string{"", "early data that must not matter"} {
			t.Run(fmt.Sprint(profile, early), func(t *testing.T) {
				cc := f.client
				cc.AllowedProfiles = []proto.Profile{profile}
				cc.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
					if req.Message == 1 {
						return []byte(early), nil
					}
					return nil, nil
				}
				p, params := establishParams(t, ctx, addr, &cc, true)
				if want := uint64(streams[profile]); params.MaxStreamsBidi != want || params.SecretFlags != wire.SecretExporter {
					t.Fatalf("early %q: initial_max_streams_bidi=%d (want %d), secret flags=%d", early, params.MaxStreamsBidi, want, params.SecretFlags)
				}
				c, err := zmux.Start(ctx, p, zmux.RoleClient, &zmux.Config{SessionPolicy: base})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Abort(0, "")
				s, err := l.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Abort(0, "")
				echo(t, ctx, c, s)
			})
		}
	}
}

// The parameters a layer carries in message 2 are the record the session
// takes as written: the server's positions then match what the client
// received and acknowledges, so a close does not wait for bytes the client
// never got. A multipath session with datagrams decides its carrier
// datagram parameters before the bootstrap pipe is attached.
func TestFirstBytesMatchWrittenParameters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	// A multipath session with datagrams offers carrier datagrams, which
	// it decides before the bootstrap pipe is attached.
	mp := func() *zmux.Config {
		return &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, EnableDatagrams: true}
	}
	l, addr := listen(t, ctx, &zmux.ListenerConfig{Config: mp(), WrapPipe: &f.server})
	p, _ := establishParams(t, ctx, addr, &f.client, true)
	c, err := zmux.Start(ctx, p, zmux.RoleClient, mp())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	echo(t, ctx, c, s)
	// The server's outbound position is what the client received.
	sp, _ := s.Pipe(0)
	cp, _ := c.Pipe(0)
	for deadline := time.Now().Add(5 * time.Second); ; {
		ss, _ := sp.Stats()
		cs, _ := cp.Stats()
		if ss.BytesSent == cs.BytesReceived {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server sent %d bytes, client received %d", ss.BytesSent, cs.BytesReceived)
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = s.CloseWithError(7, "auth")
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("client not closed")
	}
	var ae *zmux.ApplicationError
	if err := c.Wait(); !errors.As(err, &ae) || ae.ErrorCode != 7 {
		t.Fatalf("client ended with %v", err)
	}
}

// refusingGate refuses every client at Commit, after message 3.
type refusingGate struct {
	*gate
	err error
}

func (g refusingGate) Commit(_ context.Context, _ seal.CommitRequest) (any, error) {
	return nil, g.err
}

// A client the Gate refuses at Commit after message 2 carried the session's
// parameters holds a session already: the server ends it with a sealed
// CONNECTION_CLOSE after the handshake, so its Wait returns the refusal at
// once, an application close with the host's code or CONNECTION_REFUSED, and
// it does not resume or redial.
func TestCommitRefusalAfterFirstBytesClosesSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want func(error) bool
	}{
		{"application", &zmux.RefusalError{Code: 0x4e500003, Reason: "disabled"}, func(err error) bool {
			var ae *zmux.ApplicationError
			return errors.As(err, &ae) && ae.ErrorCode == 0x4e500003
		}},
		{"transport", errors.New("refused"), func(err error) bool { return errors.Is(err, zmux.ErrConnectionRefused) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			f := newFixture(t)
			f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: tc.err}
			f.server.Shaper = byName(map[string]int{"establish/reply": 1800})
			f.server.ShapingBudget = establishBudget()
			mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, ResumeTimeout: time.Minute}
			_, addr := listen(t, ctx, &zmux.ListenerConfig{Config: mp, WrapPipe: &f.server})
			p, _ := establishParams(t, ctx, addr, &f.client, true)
			c, err := zmux.Start(ctx, p, zmux.RoleClient, mp)
			if err != nil {
				if !tc.want(err) {
					t.Fatalf("Start: %v", err)
				}
				return
			}
			select {
			case <-c.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the refused session did not end")
			}
			if err := c.Wait(); !tc.want(err) {
				t.Fatalf("Wait: %v", err)
			}
		})
	}
}

func checkRemoteClose(t *testing.T, ctx context.Context, c *zmux.Conn, err error, code zmux.TransportErrorCode) {
	t.Helper()
	if c != nil {
		select {
		case <-c.Done():
			err = c.Wait()
		case <-ctx.Done():
			t.Fatal("no terminal close after Reply")
		}
	}
	var te *zmux.TransportError
	if !errors.As(err, &te) || !te.Remote || te.ErrorCode != code {
		t.Fatalf("client ended with %v, want remote %v", err, code)
	}
}

type commitHook struct {
	seal.Gate
	run func()
}

func (g commitHook) Commit(ctx context.Context, req seal.CommitRequest) (any, error) {
	g.run()
	return g.Gate.Commit(ctx, req)
}

type closeCounter struct {
	net.Conn
	closes atomic.Int32
}

func (c *closeCounter) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

func TestCarriedCloseOwnership(t *testing.T) {
	for _, which := range []string{"commit deadline", "diagnostic cancel", "config cancelled dependency", "commit refusal", "commit panic", "mode refusal", "response head failure", "invalid wrapper", "changed framing", "finish cancel", "verify cancel", "commit cancel", "config cancel", "listener close"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testCarriedClose(t, which) })
		})
	}
}

func testCarriedClose(t *testing.T, which string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	setup, stop := context.WithCancel(ctx)
	defer stop()
	f := newFixture(t)
	mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, ResumeTimeout: time.Minute}
	budget := new(zmux.MemoryBudget)
	lc := &zmux.ListenerConfig{Config: mp, MemoryBudget: budget, WrapPipe: &f.server}
	code := zmux.TransportNoError
	entered := make(chan struct{})
	hold := func() {
		close(entered)
		<-setup.Done()
	}
	switch which {
	case "commit deadline":
		f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: context.DeadlineExceeded}
		code = zmux.TransportConnectionRefused
	case "diagnostic cancel":
		f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: net.ErrClosed}
		lc.OnReject = func(zmux.RejectInfo) zmux.RejectAction { stop(); return zmux.RejectStall }
		code = zmux.TransportConnectionRefused
	case "config cancelled dependency":
		lc.SessionConfig = func(context.Context, *zmux.SessionRequest) (*zmux.Config, error) { return nil, context.Canceled }
		code = zmux.TransportConnectionRefused
	case "commit refusal":
		f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: errors.New("no")}
		code = zmux.TransportConnectionRefused
	case "commit panic":
		f.server.Gate = commitHook{f.server.Gate, func() { panic("commit") }}
		code = zmux.TransportInternalError
	case "mode refusal":
		f.server.AllowRecordMode = func(zmux.RecordPolicyInput, zmux.RecordMode, any) bool { return false }
		code = zmux.TransportConnectionRefused
	case "invalid wrapper", "changed framing":
		lc.WrapPipe = zmux.WrapPipeFunc(func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
			q, err := f.server.WrapPipe(ctx, p, h)
			if which == "changed framing" {
				q.Framing = zmux.FramingByteStream
			} else {
				q.MaxRecord = 1
			}
			return q, err
		})
		code = zmux.TransportConnectionRefused
	case "finish cancel":
		f.client.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
			if req.Message == 3 {
				stop()
				synctest.Wait()
			}
			return nil, nil
		}
	case "verify cancel":
		f.server.ClientAnchor = cancelAnchor{stop}
	case "commit cancel":
		f.server.Gate = commitHook{f.server.Gate, hold}
	case "config cancel", "listener close":
		lc.SessionConfig = func(ctx context.Context, _ *zmux.SessionRequest) (*zmux.Config, error) {
			close(entered)
			<-ctx.Done()
			return mp, nil
		}
	}
	l, err := zmux.NewListener(lc)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	a, b := net.Pipe()
	right := &closeCounter{Conn: b}
	var server net.Conn = right
	if which == "response head failure" {
		response := &lazyResponse{Conn: right}
		response.tail.Accept = func(context.Context) error { return errors.New("response head") }
		defer response.tail.Finish()
		server = response
		code = zmux.TransportConnectionRefused
	}
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(setup, zmux.NetPipe(server), zmux.PipeHint{}) }()
	p, err := seal.Establish(ctx, zmux.NetPipe(a), &f.client)
	if err != nil {
		t.Fatal(err)
	}
	if which == "commit cancel" || which == "config cancel" || which == "listener close" {
		select {
		case <-entered:
		case <-ctx.Done():
			zmux.ClosePipeIO(p)
			t.Fatal("callback did not run")
		}
		if which == "listener close" {
			_ = l.Close()
		} else {
			stop()
		}
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, mp)
	if c != nil {
		defer c.Abort(0, "")
	}
	if serverErr := <-done; serverErr == nil || right.closes.Load() != 1 || budget.Used() != 0 {
		t.Errorf("HandlePipe %v, closes %d, retained %d", serverErr, right.closes.Load(), budget.Used())
	}
	checkRemoteClose(t, ctx, c, err, code)
}

func TestCancelledReplyBoundsMissingFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		setup, stop := context.WithCancel(t.Context())
		defer stop()
		budget := new(zmux.MemoryBudget)
		l, err := zmux.NewListener(&zmux.ListenerConfig{MemoryBudget: budget, WrapPipe: &f.server})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		right := &closeCounter{Conn: b}
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(setup, zmux.NetPipe(right), zmux.PipeHint{}) }()
		f.client.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
			if req.Message == 3 {
				start := time.Now()
				stop()
				if err := <-done; err == nil || time.Since(start) != time.Second || right.closes.Load() != 1 || budget.Used() != 0 {
					t.Fatalf("HandlePipe %v after %v, closes %d, retained %d", err, time.Since(start), right.closes.Load(), budget.Used())
				}
			}
			return nil, nil
		}
		if p, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client); err == nil {
			zmux.ClosePipeIO(p)
			t.Fatal("Finish succeeded after cancellation bound")
		}
	})
}

func TestLateCommitRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.server.Gate = commitHook{refusingGate{gate: f.server.Gate.(*gate), err: &zmux.RefusalError{Code: 7, Reason: "policy"}}, func() {
			time.Sleep(2 * time.Second)
		}}
		l, err := zmux.NewListener(&zmux.ListenerConfig{HandshakeTimeout: time.Second, Config: &zmux.Config{}, WrapPipe: &f.server})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{}) }()
		p, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client)
		if err != nil {
			t.Fatal(err)
		}
		c, err := zmux.Start(t.Context(), p, zmux.RoleClient, nil)
		if c != nil {
			err = c.Wait()
		}
		ae, ok := errors.AsType[*zmux.ApplicationError](err)
		if serverErr := <-done; serverErr == nil || !ok || !ae.Remote || ae.ErrorCode != 7 || ae.ErrorMessage != "policy" {
			t.Fatalf("server %v, client %v", serverErr, err)
		}
	})
}

func TestAuthenticatedRefusalWithoutParameters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: errors.New("no")}
		l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		l.Drain("no offer")
		a, b := net.Pipe()
		right := &closeCounter{Conn: b}
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(right), zmux.PipeHint{}) }()
		p, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client)
		if err != nil {
			t.Fatal(err)
		}
		defer zmux.ClosePipeIO(p)
		err = <-done
		synctest.Wait()
		if err == nil || right.closes.Load() != 1 {
			t.Fatalf("authenticated refusal %v, immediate closes %d", err, right.closes.Load())
		}
	})
}
