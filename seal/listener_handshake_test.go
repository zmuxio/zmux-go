package seal_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/paramstest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

func bubbleConfig() *zmux.Config {
	return &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}}
}

type interruptedAnchor struct{ stop context.CancelFunc }

func (a interruptedAnchor) Verify(ctx context.Context, _ seal.VerifyInput) (seal.VerifyVerdict, error) {
	a.stop()
	return seal.VerifyVerdict{}, ctx.Err()
}

func TestListenerSilentUntilClientVerified(t *testing.T) {
	for _, name := range []string{"credential", "missing proof", "wrong proof", "unavailable", "cancel"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				setup, stop := context.WithCancel(ctx)
				defer stop()
				f := newFixture(t)
				switch name {
				case "credential":
					f.client.AllowedProfiles = []proto.Profile{proto.ProfileEstablishPSK}
					f.server.ClientAnchor = credAnchor{}
				case "missing proof", "wrong proof":
					f.client.Credential = &proto.Credential{Type: 7, Data: []byte("ok")}
					k, _ := seal.GenerateSigningKey(proto.KeyAlgMLDSA44)
					id := k.ID()
					f.server.ClientAnchor = credAnchor{proof: &id}
					if name == "wrong proof" {
						other, _ := seal.GenerateSigningKey(proto.KeyAlgMLDSA44)
						f.client.Signer = seal.KeySigner(other)
					}
				case "unavailable":
					f.client.AllowedProfiles = []proto.Profile{proto.ProfileEstablishPSKAES}
					f.server.ClientAnchor = credAnchor{err: seal.ErrVerifyUnavailable}
				case "cancel":
					f.server.ClientAnchor = interruptedAnchor{stop}
				}
				var rejected int
				budget := new(zmux.MemoryBudget)
				l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server, MemoryBudget: budget,
					OnReject: func(zmux.RejectInfo) zmux.RejectAction {
						rejected++
						if name == "unavailable" {
							return zmux.RejectStall
						}
						return zmux.RejectClose
					}})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				right := &closeCounter{Conn: b}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(setup, zmux.NetPipe(right), zmux.PipeHint{}) }()
				p, err := seal.Establish(ctx, zmux.NetPipe(a), &f.client)
				if err != nil {
					t.Fatal(err)
				}
				defer zmux.ClosePipeIO(p)
				m, err := p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
				if err != nil {
					t.Fatal(err)
				}
				paramstest.Of(t, m.Bytes())
				m.Release()
				if name == "unavailable" {
					// A stall keeps the carrier open after HandlePipe has returned.
					synctest.Wait()
					select {
					case err = <-done:
						if right.closes.Load() != 0 {
							t.Fatal("RejectStall did not retain the carrier")
						}
					default:
						t.Fatal("HandlePipe blocked instead of handing off the stall")
					}
					stop()
				}
				// Read the carrier itself. Even a partial encrypted close is a failure.
				var buf [1]byte
				n, readErr := a.Read(buf[:])
				if name != "unavailable" {
					err = <-done
				}
				if err == nil || n != 0 || readErr == nil || right.closes.Load() != 1 || budget.Used() != 0 ||
					len(f.server.Gate.(*gate).commits) != 0 || name != "cancel" && rejected != 1 || name == "cancel" && !errors.Is(err, context.Canceled) {
					t.Fatalf("post-Reply bytes %d, read %v, setup %v, rejects %d, closes %d, retained %d", n, readErr, err, rejected, right.closes.Load(), budget.Used())
				}
			})
		})
	}
}

func anonymous(f *fixture) {
	f.server.AcceptedProfiles = []proto.Profile{proto.ProfileEstablish}
	f.client.AllowedProfiles = []proto.Profile{proto.ProfileEstablish}
	f.client.Handle, f.client.PSK = nil, nil
}

// A lazy HTTP response ordinarily waits for the carrier's classification.
type lazyResponse struct {
	net.Conn
	tail carrierio.RequestTail
}

func (r *lazyResponse) RequestTail() *carrierio.RequestTail { return &r.tail }

func TestKnownEstablishFailureWithoutFirstRecord(t *testing.T) {
	for _, name := range []string{"configuration", "budget callback", "shaping", "lazy response"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				f := newFixture(t)
				anonymous(f)
				f.server.Shaper = byName(map[string]int{"establish/reply": 1800})
				cfg := &zmux.Config{Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{Budget: func() shaping.Budget {
					if name == "budget callback" {
						panic("budget")
					}
					b := shaping.Lightweight()
					b.Accounts["handshake"] = shaping.Account{Initial: 1, Ceiling: 1}
					return b
				}}}}
				var calls int
				l, err := zmux.NewListener(&zmux.ListenerConfig{Config: bubbleConfig(), WrapPipe: &f.server, Limits: zmux.ListenerLimits{FirstRecordTimeout: -1},
					SessionConfig: func(context.Context, *zmux.SessionRequest) (*zmux.Config, error) {
						calls++
						if name == "configuration" || name == "lazy response" {
							return nil, errors.New(name)
						}
						return cfg, nil
					}})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				if name == "lazy response" {
					response := &lazyResponse{Conn: b}
					response.tail.Accept = func(context.Context) error { return nil }
					defer response.tail.Finish()
					b = response
				}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{}) }()
				p, err := seal.Establish(ctx, zmux.NetPipe(a), &f.client)
				if err != nil {
					t.Fatal(err)
				}
				defer zmux.ClosePipeIO(p)
				if err = <-done; err == nil || !strings.Contains(err.Error(), name) || ctx.Err() != nil || calls != 1 || l.Stats().Rejected != 1 {
					t.Fatalf("setup %v, context %v, calls %d, stats %+v", err, ctx.Err(), calls, l.Stats())
				}
			})
		})
	}
}

type countWriteHalf struct {
	io.Writer
	closes atomic.Int32
}

func (w *countWriteHalf) Close() error { w.closes.Add(1); return nil }

func TestRefusedRawHalvesClosedOnce(t *testing.T) {
	for _, mode := range []zmux.RecordMode{zmux.RecordBound, zmux.RecordTrusted} {
		t.Run(mode.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				f := newFixture(t)
				f.client.RecordMode, f.server.AllowRecordMode = mode, anyMode
				f.server.Gate = refusingGate{gate: f.server.Gate.(*gate), err: errors.New("refused")}
				l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				exp := bytes.Repeat([]byte{7}, 32)
				r, w := &closeCounter{Conn: b}, &countWriteHalf{Writer: b}
				done := make(chan error, 1)
				go func() {
					done <- l.HandlePipe(ctx, zmux.PipeIO{R: &secureConn{Conn: r, exp: exp}, W: w}, zmux.PipeHint{})
				}()
				p, err := seal.Establish(ctx, zmux.NetPipe(&secureConn{Conn: a, exp: exp}), &f.client)
				if err != nil {
					t.Fatal(err)
				}
				c, err := zmux.Start(ctx, p, zmux.RoleClient, bubbleConfig())
				if c != nil {
					defer func() { c.Abort(0, ""); <-c.Done() }()
				}
				checkRemoteClose(t, ctx, c, err, zmux.TransportConnectionRefused)
				if err = <-done; err == nil || r.closes.Load() != 1 || w.closes.Load() != 1 {
					t.Fatalf("setup %v, closes R=%d W=%d", err, r.closes.Load(), w.closes.Load())
				}
			})
		})
	}
}

type outerReader struct {
	io.ReadCloser
	closes int
}

func (r *outerReader) Close() error { r.closes++; return r.ReadCloser.Close() }

type outerWriter struct {
	io.WriteCloser
	closes int
}

func (w *outerWriter) Close() error { w.closes++; return w.WriteCloser.Close() }

func TestInvalidLayerClosesOutermost(t *testing.T) {
	for _, name := range []string{"carried", "uncarried"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				f := newFixture(t)
				if name == "uncarried" {
					anonymous(f)
				}
				var r outerReader
				var w outerWriter
				l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: zmux.WrapPipeFunc(func(ctx context.Context, p zmux.PipeIO, h zmux.PipeHint) (zmux.PipeIO, error) {
					q, err := f.server.WrapPipe(ctx, p, h)
					if err != nil {
						return q, err
					}
					r.ReadCloser, w.WriteCloser = q.R, q.W
					q.R, q.W, q.MaxRecord = &r, &w, 1
					return q, nil
				})})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				right := &closeCounter{Conn: b}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(right), zmux.PipeHint{}) }()
				p, err := seal.Establish(ctx, zmux.NetPipe(a), &f.client)
				if err != nil {
					t.Fatal(err)
				}
				if name == "carried" {
					c, err := zmux.Start(ctx, p, zmux.RoleClient, bubbleConfig())
					if c != nil {
						defer func() { c.Abort(0, ""); <-c.Done() }()
					}
					checkRemoteClose(t, ctx, c, err, zmux.TransportConnectionRefused)
				} else {
					zmux.ClosePipeIO(p)
				}
				if err = <-done; err == nil || r.closes != 1 || w.closes != 1 || right.closes.Load() != 1 {
					t.Fatalf("setup %v, outer closes %d/%d, base closes %d", err, r.closes, w.closes, right.closes.Load())
				}
			})
		})
	}
}

type messageReads struct {
	secureMessage
	reads int
}

func (r *messageReads) ReadMessage(limit int) (zmux.ReceivedMessage, error) {
	r.reads++
	return r.msgEnd.ReadMessage(limit)
}

func TestMessageReplyCarriesFrames(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode zmux.RecordMode
		full bool
	}{
		{"sealed", zmux.RecordSealed, false},
		{"bound", zmux.RecordBound, false},
		{"trusted", zmux.RecordTrusted, false},
		{"full Reply", zmux.RecordSealed, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				f := newFixture(t)
				f.client.RecordMode, f.server.AllowRecordMode = tc.mode, anyMode
				if tc.full {
					// A PSK Reply needs 1200 bytes of key material and tags.
					// Fill all remaining room with required application data.
					n, _ := join.FitValue(proto.HandshakeFloor - proto.FrameHeaderLen(proto.Message) - 1200)
					f.client.MaxAppData = proto.HandshakeFloor
					f.server.AppData = func(context.Context, seal.AppDataRequest) ([]byte, error) { return make([]byte, n), nil }
				}
				a, b := msgPair()
				exp := endpoints{exporter: bytes.Repeat([]byte{7}, 32)}
				client := &messageReads{secureMessage: secureMessage{a, exp}}
				server := &secureMessage{b, exp}
				l, err := zmux.NewListener(&zmux.ListenerConfig{Config: bubbleConfig(), WrapPipe: &f.server})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				done := make(chan error, 1)
				go func() {
					done <- l.HandlePipe(ctx, zmux.PipeIO{R: server, W: server, Framing: zmux.FramingRecords}, zmux.PipeHint{})
				}()
				p, err := seal.Establish(ctx, zmux.PipeIO{R: client, W: client, Framing: zmux.FramingRecords}, &f.client)
				if err != nil {
					t.Fatal(err)
				}
				before := client.reads
				m, err := p.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
				if err != nil {
					t.Fatal(err)
				}
				if (client.reads != before) != tc.full {
					t.Errorf("full Reply %v, additional reads for parameters %d", tc.full, client.reads-before)
				}
				if typ, _ := varint.ConsumeVarint(m.Bytes()); typ != wire.TypeTransportParams {
					t.Fatalf("first frame type %#x, want transport parameters without Size", typ)
				}
				paramstest.Of(t, m.Bytes())
				c, err := zmux.Start(ctx, zmux.PrefixedMessagePipe(p, m, nil), zmux.RoleClient, bubbleConfig())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { c.Abort(0, ""); <-c.Done() }()
				if err = <-done; err != nil {
					t.Fatal(err)
				}
				s, err := l.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { s.Abort(0, ""); <-s.Done() }()
				if _, err = c.Observation().Ping(ctx); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

// An offer configuration that OfferConfig cannot give (invalid, or a
// panic) refuses the handshake before authentication: no session
// selection, counted as rejected, and the policy of OnReject applies.
func TestInvalidOfferConfigRefuses(t *testing.T) {
	for _, tc := range []struct {
		name string
		base func() *zmux.Config
	}{
		{"clock", func() *zmux.Config {
			return &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(nil)}}
		}},
		{"limits", func() *zmux.Config {
			return &zmux.Config{Shaping: zmux.ShapingConfig{Limits: shaping.Limits{MaxAddedDelay: shaping.MaxDelay + 1}}}
		}},
		{"panic", func() *zmux.Config { panic("offer") }},
	} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			f := newFixture(t)
			var calls int
			var reasons []string
			l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server,
				OfferConfig: func(context.Context, *zmux.OfferRequest) *zmux.Config { return tc.base() },
				OnReject: func(r zmux.RejectInfo) zmux.RejectAction {
					reasons = append(reasons, r.Reason)
					return zmux.RejectClose
				},
				SessionConfig: func(context.Context, *zmux.SessionRequest) (*zmux.Config, error) {
					calls++
					return &zmux.Config{}, nil
				}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			a, b := net.Pipe()
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{}) }()
			if _, err := seal.Establish(ctx, zmux.NetPipe(a), &f.client); err == nil {
				t.Fatalf("%s: handshake completed", tc.name)
			}
			_ = a.Close()
			serverErr := <-done
			if calls != 0 || serverErr == nil || l.Stats().Rejected != 1 || len(reasons) != 1 || reasons[0] != "gate_error" {
				t.Fatalf("%s: session selections %d, server %v, rejected %d, reasons %v", tc.name, calls, serverErr, l.Stats().Rejected, reasons)
			}
		})
	}
}
