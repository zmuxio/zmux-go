package zmux_test

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/paramstest"
	"github.com/zmuxio/zmux-go/shaping"
)

// A transform that keeps its SetupControl past its WrapPipe call can no
// longer change the carrier: its calls fail or do nothing, without a
// panic or a race with the listener, and the session it set up runs.
func TestSetupControlAfterReturn(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	checked := make(chan error, 1)
	layer := &toyLayer{stray: func(s *zmux.SetupControl, o *zmux.ParameterOffer) {
		// Until WrapPipe returns, only calls that change nothing.
		for {
			s.BeginHandshake()
			_ = s.Clock().Now()
			_ = o.Prepare()
			o.Commit()
			_, _ = s.Handoff(zmux.PipeIO{})
			if _, err := s.Offer(zmux.RecordTrusted, zmux.FramingByteStream, nil); errors.Is(err, zmux.ErrSetupDone) {
				break
			}
		}
		s.Existing()
		s.Authenticate(zmux.PipeIO{})
		s.BeginHandshake()
		o.Commit()
		var err error
		if _, ok := s.Handoff(zmux.PipeIO{}); ok {
			err = errors.New("handoff succeeded after WrapPipe returned")
		} else if e := o.Prepare(); !errors.Is(e, zmux.ErrSetupDone) {
			err = e
		}
		checked <- err
	}}
	l, addr := serveToy(t, ctx, &zmux.ListenerConfig{WrapPipe: layer})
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
	select {
	case err := <-checked:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("the late calls did not finish")
	}
	if v, ok := zmux.AdmittedAs[string](s); !ok || v != "alice" {
		t.Fatalf("AdmittedAs = %q, %v", v, ok)
	}
}

// The listener enforces the setup contract when WrapPipe returns: a
// carried record needs Prepare, Commit and Authenticate in that order,
// Existing and Authenticate exclude each other, and Offer comes before
// either.
func TestSetupContractViolations(t *testing.T) {
	for _, tc := range []struct{ misuse, want string }{
		{"commit-only", "Commit without a successful Prepare"},
		{"no-commit", "never committed"},
		{"no-auth", "without SetupControl.Authenticate"},
		{"existing", "without SetupControl.Authenticate"},
		{"both", "Existing after Authenticate"},
		{"late-offer", "Offer after Authenticate"},
	} {
		t.Run(tc.misuse, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &toyLayer{misuse: tc.misuse}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			a, b := net.Pipe()
			defer func() { _ = a.Close() }()
			go func() { _, _ = a.Write([]byte("TOY1\x05aliceFIN!")) }()
			go func() { _, _ = io.Copy(io.Discard, a) }()
			err = l.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{})
			if !errors.Is(err, zmux.ErrInvalidConfig) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("HandlePipe: %v", err)
			}
		})
	}
}

// The Locator a transform carries names no session until the transform
// returns authenticated: a Join for it is unknown while the layer waits
// for the client's confirmation, and known once the session started.
func TestCarriedLocatorHiddenUntilAuthenticated(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	committed := make(chan []byte, 1)
	mp := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}}
	l, addr := serveToy(t, ctx, &zmux.ListenerConfig{Config: mp, WrapPipe: &toyLayer{committed: committed}})
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	toyHello(t, nc, "alice")
	var rec []byte
	select {
	case rec = <-committed:
	case <-ctx.Done():
		t.Fatal("no committed record")
	}
	loc := paramstest.Locator(t, rec)
	if paramstest.Known(t, l, loc) {
		t.Fatal("a carried Locator is known before the client confirmed")
	}
	p := toyFinish(t, nc)
	_ = nc.SetDeadline(time.Time{})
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
	if !paramstest.Known(t, l, loc) {
		t.Fatal("the session's Locator is unknown once it started")
	}
}

// A HandshakePayer refuses a receipt it cannot back, paying nothing: one
// without an Allowance, beyond it, under another charge, or past the
// last message.
func TestHandshakePayerMisuse(t *testing.T) {
	b := shaping.Lightweight()
	b.Accounts["handshake"] = shaping.Account{Initial: 1000, Ceiling: 1000}
	var p zmux.HandshakePayer
	if r, ok := p.Receipt(0, 10); ok || r != (shaping.HandshakeCharge{}) {
		t.Fatal("a receipt without an Allowance")
	}
	var writes shaping.HandshakeWrites
	for i := range writes {
		allowance := p.Allowance(b, shaping.Limits{}, writes[:i], 0)
		if allowance < 10 || allowance > zmux.MinMaxRecord {
			t.Fatalf("message %d allowance %d", i, allowance)
		}
		if _, ok := p.Receipt(0, allowance+1); ok {
			t.Fatal("a receipt beyond the Allowance")
		}
		if _, ok := p.Receipt(1, 10); ok {
			t.Fatal("a receipt under another charge")
		}
		r, ok := p.Receipt(0, 10)
		if !ok || r == (shaping.HandshakeCharge{}) {
			t.Fatalf("message %d unpaid", i)
		}
		if _, ok := p.Receipt(0, 10); ok {
			t.Fatal("two receipts for one Allowance")
		}
		writes[i] = shaping.HandshakeWrite{At: time.Now(), Allowance: allowance, Extra: 10, Charge: r}
	}
	_ = p.Allowance(b, shaping.Limits{}, writes[:], 0)
	if _, ok := p.Receipt(0, 1); ok {
		t.Fatal("a receipt past the last message")
	}
}
