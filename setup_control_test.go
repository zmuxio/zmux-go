package zmux_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping"
)

// toyLayer is a secure layer written as a third party would, with the
// public setup contract only. Its handshake: the client sends "TOY1", a
// name length and a name; the server answers "OK" followed by the
// session parameters (0.5-RTT), after a padding length byte and that
// much padding; the client confirms with "FIN!". The confirmation
// authenticates the name.
type toyLayer struct {
	// refuse names the peer refused after authentication; early the one
	// refused before.
	refuse, early string
	// records returns the authenticated carrier as records, against the
	// byte-stream framing it carried the parameters for.
	records bool
	// pad is the padding of the reply, paid under budget.
	pad    uint64
	budget shaping.Budget
	// misuse breaks the setup contract: "commit-only" commits without
	// Prepare, "no-commit" prepares without Commit, "no-auth" commits
	// without Authenticate, "existing" calls Existing after Commit,
	// "both" Existing after Authenticate, "late-offer" Offer after
	// Authenticate.
	misuse string
	// committed receives the record once it is committed, before the
	// layer reads the client's confirmation.
	committed chan<- []byte
	// stray runs on its own goroutine from just before a successful
	// return: a third party that keeps the control too long.
	stray func(*zmux.SetupControl, *zmux.ParameterOffer)
}

var errToyHandshake = errors.New("toy: handshake failed")

func (t *toyLayer) WrapPipe(ctx context.Context, p zmux.PipeIO, hint zmux.PipeHint) (zmux.PipeIO, error) {
	s := hint.Setup
	head := make([]byte, 5)
	if _, err := io.ReadFull(p.R, head); err != nil {
		return zmux.PipeIO{}, err
	}
	if string(head[:4]) != "TOY1" {
		return zmux.PipeIO{}, &zmux.RejectError{Reason: "not_toy"}
	}
	s.BeginHandshake()
	name := make([]byte, head[4])
	if _, err := io.ReadFull(p.R, name); err != nil {
		return zmux.PipeIO{}, err
	}
	offer, err := s.Offer(zmux.RecordTrusted, zmux.FramingByteStream, string(name))
	if err != nil {
		return zmux.PipeIO{}, err
	}
	var writes shaping.HandshakeWrites
	var payer zmux.HandshakePayer
	if t.pad != 0 {
		allowance := payer.Allowance(t.budget, shaping.Limits{}, nil, 0)
		if allowance < t.pad {
			return zmux.PipeIO{}, errToyHandshake
		}
		receipt, ok := payer.Receipt(0, t.pad)
		if !ok {
			return zmux.PipeIO{}, errToyHandshake
		}
		writes[0] = shaping.HandshakeWrite{Allowance: allowance, Extra: t.pad, Charge: receipt}
	}
	reply := append([]byte("OK"), byte(t.pad))
	reply = append(append(reply, make([]byte, t.pad)...), offer.Record()...)
	if t.misuse != "commit-only" {
		if err := offer.Prepare(); err != nil {
			return zmux.PipeIO{}, err
		}
	}
	writes[0].At = time.Now()
	if _, err := p.W.Write(reply); err != nil {
		return zmux.PipeIO{}, err
	}
	writes[0].Baseline = uint64(len(reply)) - t.pad
	if t.misuse != "no-commit" {
		offer.Commit()
	}
	if t.committed != nil {
		t.committed <- offer.Record()
	}
	if string(name) == t.early {
		return zmux.PipeIO{}, &zmux.RefusalError{Code: 9, Reason: "early"}
	}
	fin := make([]byte, 4)
	if _, err := io.ReadFull(p.R, fin); err != nil || string(fin) != "FIN!" {
		return zmux.PipeIO{}, errToyHandshake
	}
	raw, ok := s.Handoff(p)
	if !ok {
		return zmux.PipeIO{}, context.Cause(ctx)
	}
	q := raw
	q.W = toyHalf{WriteCloser: raw.W, peer: string(name)}
	q.HandshakeWrites = writes
	switch t.misuse {
	case "no-auth":
	case "existing":
		s.Existing()
	case "both":
		s.Authenticate(q)
		s.Existing()
	case "late-offer":
		s.Authenticate(q)
		if _, err := s.Offer(zmux.RecordTrusted, zmux.FramingByteStream, nil); err != nil {
			return zmux.PipeIO{}, err
		}
	default:
		s.Authenticate(q)
	}
	if t.stray != nil {
		go t.stray(s, offer)
	}
	if string(name) == t.refuse {
		return zmux.PipeIO{}, &zmux.RefusalError{Code: 7, Reason: "policy"}
	}
	if t.records {
		// Still a secure carrier: only the framing differs from the offer.
		q.R, q.W, q.Framing = recordReader{raw.R}, toyRecords{recordWriter{raw.W}}, zmux.FramingRecords
	}
	return q, nil
}

// toyHalf is the sending half of an authenticated toy carrier.
type toyHalf struct {
	io.WriteCloser
	peer any
}

func (toyHalf) RecordMode() zmux.RecordMode { return zmux.RecordTrusted }
func (h toyHalf) CarrierPeer() any          { return h.peer }
func (toyHalf) ExportKeyingMaterial(_ string, _ []byte, n int) ([]byte, error) {
	return make([]byte, n), nil
}

// toyDial runs the client's side of the toy handshake and returns the
// carrier whose next bytes are the server's parameters.
func toyDial(t *testing.T, addr, name string) zmux.PipeIO {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	toyHello(t, c, name)
	p := toyFinish(t, c)
	_ = c.SetDeadline(time.Time{})
	return p
}

// toyHello sends the client's hello on c and reads the reply up to the
// parameters.
func toyHello(t *testing.T, c net.Conn, name string) {
	t.Helper()
	hello := append([]byte("TOY1"), byte(len(name)))
	if _, err := c.Write(append(hello, name...)); err != nil {
		t.Fatal(err)
	}
	ok := make([]byte, 3)
	if _, err := io.ReadFull(c, ok); err != nil || !bytes.Equal(ok[:2], []byte("OK")) {
		t.Fatalf("reply %q: %v", ok, err)
	}
	if _, err := io.CopyN(io.Discard, c, int64(ok[2])); err != nil {
		t.Fatal(err)
	}
}

// toyFinish confirms the handshake on c and returns its carrier.
func toyFinish(t *testing.T, c net.Conn) zmux.PipeIO {
	t.Helper()
	if _, err := c.Write([]byte("FIN!")); err != nil {
		t.Fatal(err)
	}
	return zmux.PipeIO{R: c, W: toyHalf{WriteCloser: c}, Carrier: zmux.CarrierByteStream}
}

func serveToy(t *testing.T, ctx context.Context, lc *zmux.ListenerConfig) (*zmux.Listener, string) {
	t.Helper()
	l, err := zmux.NewListener(lc)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); _ = l.Serve(ctx, ln) }()
	t.Cleanup(func() { _ = l.Close(); _ = ln.Close(); <-done })
	return l, ln.Addr().String()
}

// A third-party secure layer carries the session parameters in its
// handshake, declares its handshake phase and the peer it authenticated,
// and the client's session starts on the parameters it received.
func TestThirdPartySecureLayer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var facts, admitted any
	lc := &zmux.ListenerConfig{WrapPipe: &toyLayer{},
		OfferConfig: func(_ context.Context, r *zmux.OfferRequest) *zmux.Config { facts = r.Layer; return nil },
		SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
			admitted = r.Admitted
			return r.Offered, nil
		}}
	l, addr := serveToy(t, ctx, lc)
	c, err := zmux.Start(ctx, toyDial(t, addr, "alice"), zmux.RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if facts != "alice" || admitted != "alice" {
		t.Fatalf("OfferConfig saw %v, SessionConfig %v", facts, admitted)
	}
	if v, ok := zmux.AdmittedAs[string](s); !ok || v != "alice" {
		t.Fatalf("AdmittedAs = %q, %v", v, ok)
	}
}

// A layer that outlasts the deadline times out, also once it authenticated
// the client behind delivered parameters; it is not a failed transform.
func TestThirdPartySecureLayerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wrap := zmux.WrapPipeFunc(func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
			if _, err := (&toyLayer{}).WrapPipe(ctx, p, h); err != nil {
				return zmux.PipeIO{}, err
			}
			<-ctx.Done()
			return zmux.PipeIO{}, ctx.Err()
		})
		l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: wrap, Limits: zmux.ListenerLimits{HandshakeTimeout: time.Second},
			Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		client, server := net.Pipe()
		defer func() { _ = client.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(server), zmux.PipeHint{}) }()
		toyHello(t, client, "alice")
		drained := make(chan struct{})
		go func() { defer close(drained); _, _ = io.Copy(io.Discard, client) }()
		toyFinish(t, client)
		if err := <-done; err == nil {
			t.Fatal("late layer accepted")
		}
		if st := l.Stats(); st.TimedOut != 1 || st.SetupFailures != 0 || st.Rejected != 0 {
			t.Fatalf("stats %+v", st)
		}
		_ = l.Close()
		<-drained
	})
}

// A refusal after authentication reaches the client as its application
// close; one before authentication closes the carrier without a word.
func TestThirdPartySecureLayerRefusal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: &toyLayer{refuse: "mallory", early: "eve"}})
	for _, tc := range []struct {
		name string
		code uint64 // 0: no close
	}{{"mallory", 7}, {"eve", 0}} {
		err := func() error {
			c, err := zmux.Start(ctx, toyDial(t, addr, tc.name), zmux.RoleClient, nil)
			if err != nil {
				return err
			}
			defer func() { _ = c.Close() }()
			<-c.Done()
			return c.Wait()
		}()
		ae, closed := errors.AsType[*zmux.ApplicationError](err)
		if tc.code != 0 && (!closed || uint64(ae.ErrorCode) != tc.code) || tc.code == 0 && (closed || err == nil) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

// A refusal's close reaches a peer whose bytes the server never read: the
// server ends the carrier only after the peer does, so unread input does
// not turn the close into a reset that destroys the close at the peer.
func TestThirdPartySecureLayerRefusalUnreadInput(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: &toyLayer{refuse: "mallory"}})
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := c.Write(append([]byte("TOY1\x07"), "mallory"...)); err != nil {
		t.Fatal(err)
	}
	ok := make([]byte, 3)
	if _, err := io.ReadFull(c, ok); err != nil {
		t.Fatal(err)
	}
	// The confirmation and input the refusal leaves unread.
	if _, err := c.Write(append([]byte("FIN!"), make([]byte, 4096)...)); err != nil {
		t.Fatal(err)
	}
	if err := c.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	rest, err := io.ReadAll(c)
	if err != nil {
		t.Fatalf("after %d bytes: %v", len(rest), err)
	}
}

// recordReader and recordWriter frame records with a 4-byte length.
type recordReader struct{ io.ReadCloser }

func (r recordReader) ReadMessage(limit int) (zmux.ReceivedMessage, error) {
	var h [4]byte
	if _, err := io.ReadFull(r.ReadCloser, h[:]); err != nil {
		return zmux.ReceivedMessage{}, err
	}
	n := int(binary.BigEndian.Uint32(h[:]))
	if n > limit {
		return zmux.ReceivedMessage{}, zmux.ErrMessageTooLarge
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r.ReadCloser, b); err != nil {
		return zmux.ReceivedMessage{}, err
	}
	return zmux.CopyMessage(b), nil
}

type recordWriter struct{ io.WriteCloser }

type toyRecords struct{ recordWriter }

func (toyRecords) RecordMode() zmux.RecordMode { return zmux.RecordTrusted }

func (w recordWriter) WriteMessage(b []byte) error {
	_, err := w.WriteCloser.Write(append(binary.BigEndian.AppendUint32(nil, uint32(len(b))), b...))
	return err
}

func (w recordWriter) Write(b []byte) (int, error) {
	if err := w.WriteMessage(b); err != nil {
		return 0, err
	}
	return len(b), nil
}

// An ordinary transform may change the carrier's framing: no parameters
// were bound to the framing it received.
func TestWrapPipeChangesFraming(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	l, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: zmux.WrapPipeFunc(func(_ context.Context, p zmux.PipeIO, _ zmux.PipeHint) (zmux.PipeIO, error) {
		p.R, p.W, p.Framing = recordReader{p.R}, recordWriter{p.W}, zmux.FramingRecords
		return p, nil
	})})
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	p := zmux.PipeIO{R: recordReader{nc}, W: recordWriter{nc}, Framing: zmux.FramingRecords, Carrier: zmux.CarrierByteStream}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
}

// A transform that carried the parameters cannot change the framing they
// were offered for: the listener refuses the session after them.
func TestCarriedParametersBindFraming(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: &toyLayer{records: true}})
	c, err := zmux.Start(ctx, toyDial(t, addr, "alice"), zmux.RoleClient, nil)
	if err == nil {
		<-c.Done()
		err = c.Wait()
	}
	if !errors.Is(err, zmux.ErrConnectionRefused) {
		t.Fatalf("session %v", err)
	}
}

// A third-party layer pays its handshake padding with a HandshakePayer:
// the session funds the receipt from its own budget, and refuses the
// carrier when its budget cannot.
func TestThirdPartyHandshakePayment(t *testing.T) {
	const pad = 40
	for _, tc := range []struct {
		name    string
		initial uint64
	}{{"funded", 1000}, {"short", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			budget := func(n uint64) shaping.Budget {
				b := shaping.Lightweight()
				b.Accounts["handshake"] = shaping.Account{Kind: shaping.KindBalance, Initial: n, Ceiling: n}
				return b
			}
			// The layer pays under a budget the session's own matches in
			// all but its balance.
			l, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: &toyLayer{pad: pad, budget: budget(1000)},
				Config: &zmux.Config{Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{Budget: func() shaping.Budget { return budget(tc.initial) }}}}})
			c, err := zmux.Start(ctx, toyDial(t, addr, "alice"), zmux.RoleClient, nil)
			if tc.initial < pad {
				if err == nil {
					<-c.Done()
					err = c.Wait()
				}
				if err == nil {
					t.Fatal("an unfunded handshake started a session")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = c.Close() }()
			s, err := l.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			if a := s.Shaping().Readings().Accounts["handshake"]; a.ConsumedBytes != pad || a.Left != tc.initial-pad {
				t.Fatalf("handshake account %+v", a)
			}
		})
	}
}

// A RefusalError of SessionConfig reaches the client as its application
// close, behind the parameters the listener already sent.
func TestSessionConfigRefusalCode(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	l, err := zmux.NewListener(&zmux.ListenerConfig{
		SessionConfig: func(context.Context, *zmux.SessionRequest) (*zmux.Config, error) {
			return nil, fmt.Errorf("no seat: %w", &zmux.RefusalError{Code: 42, Reason: "full"})
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	x, y := net.Pipe()
	served := make(chan error, 1)
	go func() { served <- l.HandlePipe(ctx, zmux.NetPipe(y), zmux.PipeHint{}) }()
	c, err := zmux.Start(ctx, zmux.NetPipe(x), zmux.RoleClient, nil)
	if err == nil {
		<-c.Context().Done()
		err = context.Cause(c.Context())
		_ = c.Close()
	}
	var closed *zmux.ApplicationError
	if !errors.As(err, &closed) || closed.ErrorCode != 42 || closed.ErrorMessage != "full" || !closed.Remote {
		t.Fatalf("client error %v", err)
	}
	var refusal *zmux.RefusalError
	if err := <-served; !errors.As(err, &refusal) || l.Stats().Rejected != 1 {
		t.Fatalf("HandlePipe %v, stats %+v", err, l.Stats())
	}
}
