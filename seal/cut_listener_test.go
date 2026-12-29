package seal_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// Before the full Hello the listener cannot reply. A sink and a blocked
// writer therefore see the same input and have no pending output.
func TestCutSealedListener(t *testing.T) {
	v := establishVectors(t)["profile1-sealed-empty"]
	var joins []struct {
		Name  string
		Hello string `json:"hello_stream"`
	}
	data, err := os.ReadFile("proto/testdata/vectors/join.json")
	readFirstMessageJSON(t, data, err, &joins)
	var join []byte
	for _, j := range joins {
		if j.Name == "suite1-group1-sealed-i-phase0" {
			join = firstMessageHex(t, j.Hello)
		}
	}
	for _, flight := range []struct {
		name  string
		hello []byte
	}{{"Establish", v.hello(t, proto.Stream)}, {"Join", join}} {
		for _, mode := range []string{"eof", "reset", "silent"} {
			t.Run(flight.name+"/"+mode, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					if len(flight.hello) == 0 {
						t.Fatal("missing Hello")
					}
					cfg := v.server(t)
					budget := new(zmux.MemoryBudget)
					const limit = 2 * time.Second
					listener, err := zmux.NewListener(&zmux.ListenerConfig{Config: bubbleConfig(), WrapPipe: &cfg, MemoryBudget: budget, Limits: zmux.ListenerLimits{MaxPending: 1, FirstRecordTimeout: limit, HandshakeTimeout: limit}})
					if err != nil {
						t.Fatal(err)
					}
					defer func() { _ = listener.Close() }()
					for n := range flight.hello {
						a, b := net.Pipe()
						done := make(chan error, 1)
						go func() { done <- listener.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{}) }()
						if n > 0 {
							if _, err := a.Write(flight.hello[:n]); err != nil {
								t.Fatalf("Go %s inbound step=1 %s byte=%d: %v", flight.name, mode, n, err)
							}
						}
						synctest.Wait()
						time.Sleep(limit - time.Nanosecond)
						synctest.Wait()
						if len(done) != 0 {
							t.Fatalf("Go %s inbound step=1 %s byte=%d: early %v", flight.name, mode, n, <-done)
						}
						switch mode {
						case "reset":
							_ = b.Close()
						case "eof":
							_ = a.Close()
						case "silent":
							time.Sleep(time.Nanosecond)
						}
						err := <-done
						_ = a.Close()
						synctest.Wait()
						if err == nil || budget.Used() != 0 || listener.Stats().Refused != 0 {
							t.Fatalf("Go %s inbound step=1 %s byte=%d: %v used=%d %+v", flight.name, mode, n, err, budget.Used(), listener.Stats())
						}
					}
					if mode == "silent" && listener.Stats().TimedOut != uint64(len(flight.hello)) {
						t.Fatal(listener.Stats())
					}
				})
			})
		}
	}
}

// Each unshaped flight occupies one write. A sender cut can fail that
// write. For a receiver cut the carrier owns the suffix already. A blocked
// carrier withholds completion until cancellation, even after the last byte.
type flightCut struct {
	join, receiver bool
	step, position int
	mode           string
	hit            chan struct{}
	n, size, head  int
}

// At a receiver cut the transport takes the complete write. Its reader
// consumes the suffix without exposing it to the handshake.
type cutReader struct {
	*io.PipeReader
	cut             *flightCut
	from, delivered int
}

func (r *cutReader) Read(dst []byte) (int, error) {
	for {
		n, err := r.PipeReader.Read(dst)
		if !r.cut.receiver || r.from != r.cut.step%2 || err != nil {
			return n, err
		}
		select {
		case <-r.cut.hit:
			m := min(n, r.cut.n-r.delivered)
			if m > 0 {
				r.delivered += m
				return m, nil
			}
		default:
			return n, nil
		}
	}
}

type cutWriter struct {
	*io.PipeWriter
	cut       *flightCut
	from, seq int
	closed    chan struct{}
	once      sync.Once
}

func (w *cutWriter) Close() error {
	w.once.Do(func() { close(w.closed) })
	return w.PipeWriter.Close()
}
func (w *cutWriter) Write(b []byte) (int, error) {
	c := w.cut
	step := w.seq*2 + w.from
	w.seq++
	n := 0
	target := step == c.step
	if target {
		head := proto.FrameHeaderLen(proto.Stream)
		if c.join {
			if step == 0 {
				head += 4 + int(b[3]) + 32
			}
			if step == 1 {
				head += 1 + 32
			}
		} else if step == 0 {
			head = proto.HelloHeaderLen(proto.Stream, proto.ProfileEstablishPSK)
		}
		c.size = len(b)
		c.head = head
		n = c.position - 2
		if n < 0 {
			n = len(b) - c.position
		}
		c.n = n
		close(c.hit)
		size := n
		if c.receiver {
			size = len(b)
		}
		if size > 0 {
			if m, err := w.PipeWriter.Write(b[:size]); err != nil {
				return m, err
			}
		}
	} else {
		select {
		case <-c.hit:
			if w.from != c.step%2 && (c.mode == "half" || c.mode == "one-way") {
				return w.PipeWriter.Write(b)
			}
		default:
			return w.PipeWriter.Write(b)
		}
	}
	switch c.mode {
	case "eof", "half", "reset":
		var err error
		if c.mode == "reset" {
			err = syscall.ECONNRESET
		}
		_ = w.CloseWithError(err)
		if target && (c.receiver || n == len(b)) {
			return len(b), nil
		}
		return n, io.ErrClosedPipe
	case "block":
		<-w.closed
		return n, io.ErrClosedPipe
	default:
		return len(b), nil
	}
}
func (c *flightCut) run(t *testing.T) {
	const limit = 2 * time.Second
	f := newFixture(t)
	f.client.AllowedProfiles = []proto.Profile{proto.ProfileEstablishPSK}
	cfg := bubbleConfig()
	cfg.Multipath.SteadyAttachments = 2
	cfg.Timeouts.JoinTimeout = limit
	budget := new(zmux.MemoryBudget)
	l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, WrapPipe: &f.server, MemoryBudget: budget, Limits: zmux.ListenerLimits{FirstRecordTimeout: limit, HandshakeTimeout: limit, PendingJoinTimeout: limit, MaxPending: 1}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	handle := func(p zmux.PipeIO) chan error {
		ch := make(chan error, 1)
		go func() { ch <- l.HandlePipe(t.Context(), p, zmux.PipeHint{}) }()
		return ch
	}
	var client, server *zmux.Conn
	if c.join {
		a, b := net.Pipe()
		bootstrap := handle(zmux.NetPipe(b))
		p, e := seal.Establish(ctx, zmux.NetPipe(a), &f.client)
		if e != nil {
			t.Fatal(e)
		}
		client, e = zmux.Start(ctx, p, zmux.RoleClient, cfg)
		if e != nil {
			t.Fatal(e)
		}
		defer client.Abort(42, "")
		server, e = l.Accept(ctx)
		if e != nil {
			t.Fatal(e)
		}
		if e = <-bootstrap; e != nil {
			t.Fatal(e)
		}
		synctest.Wait()
	}
	x, y := io.Pipe()
	u, v := io.Pipe()
	a := zmux.PipeIO{R: &cutReader{PipeReader: u, cut: c, from: 1}, W: &cutWriter{PipeWriter: y, cut: c, closed: make(chan struct{})}}
	b := zmux.PipeIO{R: &cutReader{PipeReader: x, cut: c}, W: &cutWriter{PipeWriter: v, cut: c, from: 1, closed: make(chan struct{})}}
	accept := handle(b)
	result := make(chan error, 1)
	var established zmux.PipeIO
	go func() {
		var e error
		if c.join {
			_, e = client.AddPipe(t.Context(), a, zmux.PipeOptions{RecordMode: zmux.Set(zmux.RecordSealed)})
		} else {
			established, e = seal.Establish(ctx, a, &f.client)
		}
		result <- e
	}()
	synctest.Wait()
	select {
	case <-c.hit:
	default:
		t.Fatalf("missed step: result=%d accept=%d", len(result), len(accept))
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("byte=%d/%d", c.n, c.size)
		}
	})
	time.Sleep(limit - time.Nanosecond)
	synctest.Wait()
	silent := c.mode == "sink" || c.mode == "block" || c.mode == "one-way"
	if silent && (len(accept) != 0 && (!c.join || c.step == 0 || c.n != c.size) || l.Stats().TimedOut != 0) {
		t.Fatalf("early listener %+v", l.Stats())
	}
	if silent && c.step < 2 && c.n < c.size && len(result) != 0 {
		t.Fatalf("early initiator %v", <-result)
	}
	time.Sleep(time.Nanosecond)
	synctest.Wait()
	if len(result) == 0 || len(accept) == 0 {
		t.Fatalf("expired: result=%d accept=%d stats=%+v", len(result), len(accept), l.Stats())
	}
	ce, se := <-result, <-accept
	full := c.n == c.size
	if ce == nil && c.step != 2 && !full {
		t.Fatal("premature initiator success")
	}
	if se == nil && (!c.join || c.step == 0 || !full) {
		t.Fatal("premature listener success")
	}
	if silent && se != nil && l.Stats().TimedOut != 1 {
		t.Fatalf("listener %v %+v", se, l.Stats())
	}
	if silent && ce != nil && c.step < 2 && !full && !errors.Is(ce, context.DeadlineExceeded) && !errors.Is(ce, zmux.ErrJoinTimeout) && !errors.Is(ce, seal.ErrNoReply) {
		t.Fatalf("initiator: %T %v", ce, ce)
	}
	if c.join {
		for _, end := range []*zmux.Conn{client, server} {
			select {
			case <-end.Done():
				t.Fatal("lost original session", end.Wait())
			default:
			}
			end.Abort(42, "")
		}
	} else if ce == nil {
		zmux.ClosePipeIO(established)
	}
	_ = l.Close()
	synctest.Wait()
	if c.join {
		_ = client.Wait()
		_ = server.Wait()
	}
	synctest.Wait()
	if budget.Used() != 0 || l.Adapter().MemoryUsed() != 0 {
		t.Fatal("budget", budget.Used(), l.Adapter().MemoryUsed())
	}
}

func TestCutSealedDriver(t *testing.T) {
	for pipe, kind := range []string{"Establish", "Join"} {
		for step, flight := range []string{"Hello", "Reply", []string{"Finish", "Confirm"}[pipe]} {
			for _, receiver := range []bool{false, true} {
				for _, mode := range []string{"eof", "reset", "half", "sink", "block", "one-way"} {
					// Discover the locator length on the first run.
					for pos, count := 0, 1; pos < count; pos++ {
						t.Run(fmt.Sprintf("Go/%s/%s/step%d/pipe%d/from%d/receiver=%t/%s/position%d", kind, flight, step, pipe, step%2, receiver, mode, pos), func(t *testing.T) {
							c := &flightCut{join: pipe == 1, step: step, receiver: receiver, mode: mode, position: pos, hit: make(chan struct{})}
							synctest.Test(t, c.run)
							count = c.head + 4
						})
					}
				}
			}
		}
	}
}
