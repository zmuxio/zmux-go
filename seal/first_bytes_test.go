package seal_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/varint"
)

// firstBytesRun is one Establish against a listener whose seal layer is
// offered the session's parameters (zmux.PipeHint.FirstBytes).
type firstBytesRun struct {
	offered chan []byte // the bytes offered, once the layer asked for them
	carried chan int    // FirstBytes.Sent once the layer returned
	l       *zmux.Listener
	addr    string
}

func newFirstBytesRun(t *testing.T, ctx context.Context, f *fixture) *firstBytesRun {
	t.Helper()
	return newFirstBytesRunWith(t, ctx, f, nil)
}

func newFirstBytesRunWith(t *testing.T, ctx context.Context, f *fixture, hook func(context.Context, *zmux.CarrierInfo, any) (*zmux.Config, error)) *firstBytesRun {
	t.Helper()
	return newFirstBytesRunOn(t, ctx, f, hook, &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}})
}

func newFirstBytesRunOn(t *testing.T, ctx context.Context, f *fixture, hook func(context.Context, *zmux.CarrierInfo, any) (*zmux.Config, error), cfg *zmux.Config) *firstBytesRun {
	t.Helper()
	r := &firstBytesRun{offered: make(chan []byte, 1), carried: make(chan int, 1)}
	wrap := func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
		if fb := h.FirstBytes; fb != nil {
			bytesOf := fb.Bytes
			fb.Bytes = func(mode zmux.RecordMode, peer any) []byte {
				b := bytesOf(mode, peer)
				r.offered <- bytes.Clone(b)
				return b
			}
		}
		q, err := f.server.WrapPipe(ctx, p, h)
		sent := 0
		if h.FirstBytes != nil {
			sent = h.FirstBytes.Sent
		}
		r.carried <- sent
		return q, err
	}
	r.l, r.addr = listen(t, ctx, &zmux.ListenerConfig{
		Config:        cfg,
		WrapPipe:      zmux.WrapPipeFunc(wrap),
		SessionConfig: hook,
	})
	return r
}

// paramsLocator is the Session Locator in a parameters record.
func paramsLocator(t *testing.T, rec []byte) []byte {
	t.Helper()
	p := paramsOf(t, rec)
	if len(p.Locator) == 0 {
		t.Fatal("no Locator in the parameters")
	}
	return p.Locator
}

// paramsOf decodes a parameters record.
func paramsOf(t *testing.T, rec []byte) wire.Params {
	t.Helper()
	body := rec // a sealed carrier's record
	typ, n := varint.ConsumeVarint(body)
	if typ != wire.TypeTransportParams { // a byte stream's: length first
		_, m := varint.ConsumeVarint(rec)
		body = rec[m:]
		typ, n = varint.ConsumeVarint(body)
	}
	if typ != wire.TypeTransportParams {
		t.Fatalf("first bytes are no parameters record: type %#x", typ)
	}
	size, m := varint.ConsumeVarint(body[n:])
	var p wire.Params
	if err := wire.DecodeParams(body[n+m:n+m+int(size)], &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// knownLocator reports whether a Join Hello for loc names a session of l.
func knownLocator(t *testing.T, l *zmux.Listener, loc []byte) bool {
	t.Helper()
	g, _ := join.LookupGroup(join.GroupX25519MLKEM768)
	j, err := join.NewJoiner(join.JoinerConfig{Suite: join.Preferred([]uint64{join.SuiteAES}), Group: g, Mode: join.Sealed,
		Framing: join.Stream, Locator: loc, PSK: bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	h, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: 2, Direction: 2}})
	if err != nil {
		t.Fatal(err)
	}
	known, _ := l.Adapter().KnownJoin(h)
	return known
}

// In XXhfs+psk0 the server's parameters go in message 2 (item 3,
// secure-carrier/SPEC.md Section 6.3); their Locator names no session
// before message 3 verifies (Section 5 rule 4), and the client reads them
// without another read of the carrier.
func TestFirstBytesInMessage2(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	r := newFirstBytesRun(t, ctx, f)
	hold, held := make(chan struct{}), make(chan struct{})
	cc := f.client
	cc.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
		if req.Message == 3 {
			close(held)
			<-hold
		}
		return nil, nil
	}
	nc := &readCount{Conn: dial(t, r.addr)}
	type result struct {
		err error
		p   zmux.PipeIO
	}
	done := make(chan result, 1)
	go func() { p, err := seal.Establish(ctx, zmux.NetPipe(nc), &cc); done <- result{err, p} }()
	rec := <-r.offered
	<-held // message 2 is in, message 3 is not out
	loc := paramsLocator(t, rec)
	if knownLocator(t, r.l, loc) {
		t.Fatal("the Locator names a session before message 3 verified")
	}
	close(hold)
	res := <-done
	if res.err != nil {
		t.Fatal(res.err)
	}
	if sent := <-r.carried; sent != len(rec) {
		t.Fatalf("message 2 carried %d of %d bytes", sent, len(rec))
	}
	before := nc.reads()
	// A sealed carrier gives its records as messages.
	m, err := res.p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.Bytes(), rec) {
		t.Fatalf("first record %d bytes", m.Len())
	}
	if nc.reads() != before {
		t.Fatal("the parameters came after the handshake, not in message 2")
	}
	// Put the record back and run the session: its Locator is known now.
	c, err := zmux.Start(ctx, zmux.PrefixedMessagePipe(res.p, m, nil), zmux.RoleClient, &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := r.l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	echo(t, ctx, c, s)
	if !knownLocator(t, r.l, loc) {
		t.Fatal("the session's Locator is unknown once it started")
	}
}

// In XXhfs message 2 knows no carrier first bytes: the parameters follow at
// completion.
func TestFirstBytesAtCompletionWithoutPSK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	f.server.AcceptedProfiles = []proto.Profile{proto.ProfileEstablish}
	f.client.AllowedProfiles = []proto.Profile{proto.ProfileEstablish}
	f.client.Handle, f.client.PSK = nil, nil
	r := newFirstBytesRun(t, ctx, f)
	p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, r.addr)), &f.client)
	if err != nil {
		t.Fatal(err)
	}
	if sent := <-r.carried; sent != 0 {
		t.Fatalf("message 2 of XXhfs carried %d bytes", sent)
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := r.l.Accept(ctx)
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

// A per-peer SessionConfig picks the configuration by the PSK identity,
// known after message 1: the parameters in message 2 are the chosen
// configuration's, still carried at the earliest point, whatever the
// client's message 1 data is (SPEC.md Section 6.1 rule 4).
func TestFirstBytesFollowPerPeerConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	base := zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}
	chosen := &zmux.Config{SessionPolicy: base, MaxIncomingStreams: 7,
		PipeAuth: zmux.PipeAuth{PSK: []byte{1}, Exporter: true}}
	other := &zmux.Config{SessionPolicy: base, MaxIncomingStreams: 9}
	hook := func(_ context.Context, info *zmux.CarrierInfo, _ any) (*zmux.Config, error) {
		if bytes.Equal(info.SealPSKIdentity, f.handle) {
			return chosen, nil
		}
		return other, nil
	}
	r := newFirstBytesRunWith(t, ctx, f, hook)
	for _, early := range []string{"", "early data that must not matter"} {
		cc := f.client
		cc.AppData = func(_ context.Context, req seal.AppDataRequest) ([]byte, error) {
			if req.Message == 1 {
				return []byte(early), nil
			}
			return nil, nil
		}
		p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, r.addr)), &cc)
		if err != nil {
			t.Fatal(err)
		}
		rec := <-r.offered
		if sent := <-r.carried; sent != len(rec) {
			t.Fatalf("message 2 carried %d of %d bytes", sent, len(rec))
		}
		params := paramsOf(t, rec)
		if params.MaxStreamsBidi != 7 || params.SecretFlags != wire.SecretExporter {
			t.Fatalf("early %q: initial_max_streams_bidi=%d, secret flags=%d", early, params.MaxStreamsBidi, params.SecretFlags)
		}
		zmux.ClosePipeIO(p)
	}
}

// A client from before the offer in message 1 parses item 3 of message 2
// but drops its value. The server keeps the session's parameters for after
// the handshake then, and the session runs.
func TestFirstBytesNotSentToLegacyClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	f := newFixture(t)
	r := newFirstBytesRun(t, ctx, f)
	restore := seal.SetLegacyClient()
	defer restore()
	cc := f.client
	p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, r.addr)), &cc)
	if err != nil {
		t.Fatal(err)
	}
	if sent := <-r.carried; sent != 0 {
		t.Fatalf("message 2 carried %d first bytes to a client that did not offer", sent)
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := r.l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	echo(t, ctx, c, s)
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
	r := newFirstBytesRunOn(t, ctx, f, nil, mp())
	cc := f.client
	p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, r.addr)), &cc)
	if err != nil {
		t.Fatal(err)
	}
	if sent := <-r.carried; sent == 0 {
		t.Fatal("the parameters did not go in message 2")
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, mp())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := r.l.Accept(ctx)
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
		{"application", &seal.RefusalError{Code: 0x4e500003, Reason: "disabled"}, func(err error) bool {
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
			mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, ResumeTimeout: time.Minute}
			r := newFirstBytesRunOn(t, ctx, f, nil, mp)
			cc := f.client
			p, err := seal.Establish(ctx, zmux.NetPipe(dial(t, r.addr)), &cc)
			if err != nil {
				t.Fatal(err)
			}
			if sent := <-r.carried; sent == 0 {
				t.Fatal("the parameters did not go in message 2")
			}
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
