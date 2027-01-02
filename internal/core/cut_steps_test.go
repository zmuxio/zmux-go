package core

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

const (
	cutHandshake = 2 * Second
	cutIdle      = 4 * Second
	cutGrace     = 3 * Second
)

type cutStep struct {
	pipe                       uint64
	from, size                 int
	write, short, transferring bool
}

type interruption struct {
	mode             string
	at, from, prefix int
	single           bool
	target           uint64
}

// Keep the existing virtual carrier's writes and deliveries separate.
// There is one lane per pipe. The tape includes only nonempty I/O.
type cutReplay struct {
	*cwSim
	pending [2][2]*Batch
	interruption
	trace                                      []cutStep
	second                                     uint64
	hit, short, transferring, flightInProgress bool
	code                                       uint64
	original                                   []byte
	unfinished                                 *Stream
}

func newCutReplay(t *testing.T, script string, cut interruption) *cutReplay {
	t.Helper()
	cfg := cwConfigs()
	if script == "multi" || script == "resume" {
		cfg = cwMPConfigs()
	}
	for i := range cfg {
		c := &cfg[i]
		if script == "multi" {
			c.Policy, c.SpreadChunk = PolicySpreadRoundRobin, 8192
			c.Probation = 0
			c.Redundancy = false
		}
		c.KeepAlive, c.DeadTimeout = -1, -1
		c.HandshakeTimeout, c.JoinTimeout = cutHandshake, cutHandshake
		c.Local.MaxIdleTimeout = uint64(cutIdle / Millisecond)
		c.Local.MaxStreamDataBidiRem = 16384
		c.Local.Has |= wire.HasDatagram
		c.Local.MaxDatagramFrameSize = 65535
		if script == "resume" {
			c.Local.Has |= wire.HasResume
			c.Local.ResumeGrace = uint64(cutGrace / Millisecond)
			c.Resume = cutGrace
		}
		if err := c.ReserveReceive(); err != nil {
			t.Fatal(err)
		}
	}
	m := newCWSim(t, cfg, CarrierInfo{}, 0)
	m.seed([2]uint64{1, 2})
	for _, s := range m.end {
		s.greaseFirst = false
	}
	var code uint64 = 42
	if script == "together" {
		code = 0
	}
	return &cutReplay{cwSim: m, interruption: cut, short: true, code: code}
}

func (r *cutReplay) move() bool {
	for {
		moved := false
		for from, s := range r.end {
			for _, p := range s.pipes {
				if p.out == nil || p.out.failed {
					continue
				}
				id := p.id
				if !s.WantsWrite(id, 0) {
					continue
				}
				b := GetBatch()
				if !s.PollTransmit(id, 0, b, DefaultBatch, r.now) {
					PutBatch(b)
					continue
				}
				data := b.Flat()
				s.WriteDone(b, b.Len(), nil, r.now)
				PutBatch(b)
				if len(data) == 0 {
					continue
				}
				moved = true
				step := cutStep{id, from, len(data), true, r.short, r.transferring}
				r.trace = append(r.trace, step)
				l := r.link(from, id, 0)
				l.q = append(l.q, cwMsg{data: data, at: r.now})
				if r.checkpoint(id) {
					return false
				}
				r.deliver(1 - from)
				step.write = false
				r.trace = append(r.trace, step)
				if r.checkpoint(id) {
					return false
				}
			}
			r.carrier(from)
		}
		if !moved {
			return true
		}
	}
}

func (r *cutReplay) checkpoint(id uint64) bool {
	if r.mode == "" || len(r.trace) != r.at {
		return false
	}
	r.hit = true

	for _, p := range []uint64{0, r.second} {
		if r.single && p != r.target {
			continue
		}
		for _, from := range []int{r.from, 1 - r.from} {
			l := r.link(from, p, 0)
			if from != r.from && (r.mode == "half" || r.mode == "one-way") {
				r.deliver(1 - from)
				continue
			}
			if r.prefix > 0 && p == id && from == r.from {
				l.q[0].data = l.q[0].data[:r.prefix]
				r.deliver(1 - from)
			}
			l.q = nil
			l.silent = true
			switch r.mode {
			case "eof", "half":
				r.end[1-from].PipeEnded(p, 0, true, len(l.rx) != 0, nil, nil, r.now)
			case "reset":
				r.end[from].PipeWriteFailed(p, 0, errCWDead, nil, r.now)
				r.end[1-from].PipeEnded(p, 0, false, len(l.rx) != 0, errCWDead, nil, r.now)
			}
		}
		if r.second == 0 {
			break
		}
	}
	if r.single && r.target == 0 && r.flightInProgress && r.end[0].Err() == nil && r.end[1].Err() == nil {
		// Continue the independent Join on its good carrier.
		return false
	}
	r.deliver(0)
	r.deliver(1)
	if r.single && (!r.short && r.transferring || r.target != 0 && (!r.short || r.flightInProgress)) {
		r.survive()
	}
	r.settle()
	return true
}

// The original stream, if any, remains ahead of this new stream.
func (r *cutReplay) survive() {
	a, b := r.end[0], r.end[1]
	if r.unfinished != nil {
		if n, err := a.Write(r.unfinished, r.original[8192:], true); n != 8192 || err != nil {
			r.t.Fatalf("continue %d: %v", n, err)
		}
	}
	if r.original != nil {
		r.verifyStream(true, r.original)
	}
	k, err := a.TryOpen(false, nil, nil)
	if err != nil || k == nil {
		r.t.Fatal(err)
	}
	want := cwPayload(4097, 17)
	if n, err := a.Write(k, want, true); n != len(want) || err != nil {
		r.t.Fatalf("write %d: %v", n, err)
	}
	r.verifyStream(false, want)
	a.Close(r.code, nil)
	b.Close(r.code, nil)
}
func (r *cutReplay) verifyStream(bidi bool, want []byte) {
	a, b := r.end[0], r.end[1]
	var in *Stream
	var got []byte
	done := false
	for deadline := r.now.Add(cutIdle); r.now < deadline && !done; {
		r.advanceCut(r.now.Add(10 * Millisecond))
		if in == nil {
			in, _ = b.TryAccept(bidi)
		}
		if in != nil {
			var buf [1024]byte
			n, fin, err := b.Read(in, buf[:])
			if err != nil {
				r.t.Fatal(err)
			}
			got = append(got, buf[:n]...)
			done = fin
		}
	}
	if !done || !bytes.Equal(got, want) || a.Err() != nil || b.Err() != nil {
		r.t.Fatalf("survivor: got %d, fin=%v, %v %v", len(got), done, a.Err(), b.Err())
	}
}

func (r *cutReplay) advanceCut(end Time) {
	for {
		next := end
		for _, s := range r.end {
			if d := s.NextTimeout(); d > r.now && d < next {
				next = d
			}
		}
		r.dispatch(next)
		if next == end {
			return
		}
	}
}
func (r *cutReplay) dispatch(now Time) {
	r.now = now
	for i, s := range r.end {
		s.SetNow(now)
		if s.NextTimeout() <= now {
			s.HandleTimeout(now)
		}
		r.carrier(i)
		if r.mode == "block" {
			for index, id := range []uint64{0, r.second} {
				if index == 1 && id == 0 || r.single && id != r.target || r.pending[i][index] != nil || !s.WantsWrite(id, 0) {
					continue
				}
				b := GetBatch()
				if s.PollTransmit(id, 0, b, DefaultBatch, now) {
					r.pending[i][index] = b
				} else {
					PutBatch(b)
				}
			}
			if !r.single {
				continue
			}
			// The other writer can still make progress.
			id := r.second - r.target
			if s.WantsWrite(id, 0) {
				b := GetBatch()
				if s.PollTransmit(id, 0, b, DefaultBatch, now) {
					l := r.link(i, id, 0)
					l.q = append(l.q, cwMsg{data: b.Flat(), at: now})
					s.WriteDone(b, b.Len(), nil, now)
				}
				PutBatch(b)
			}
		} else {
			r.flush(i)
		}
		r.deliver(i ^ 1)
	}
}

func (r *cutReplay) settle() {
	start := r.now
	r.advanceCut(start)
	type wait struct{ open, accept *Signal }
	var waits [2]wait
	var limits [2]Duration
	var kinds [2]CloseKind
	for i, s := range r.end {
		if s.state < StateClosing {
			waits[i] = wait{NewSignal(), NewSignal()}
			s.WaitOpen(true, waits[i].open)
			s.WaitAccept(false, waits[i].accept)
		}
		silent := r.mode == "sink" || r.mode == "block" || r.mode == "one-way" && i != r.from
		if r.single || !silent {
			continue
		}
		switch s.state {
		case StateClosing, StateClosed:
			continue
		case StateEstablishing:
			limits[i], kinds[i] = cutHandshake, CloseHandshakeTimeout
		case StateSuspended:
			limits[i], kinds[i] = cutGrace, CloseResumeTimeout
		case StateActive, StateDraining:
			limits[i], kinds[i] = s.timers.lastActivity.Add(cutIdle).Sub(start), CloseIdle
		}
	}
	for _, d := range []Duration{cutHandshake, cutGrace, cutIdle, cutHandshake + cutGrace} {
		r.advanceCut(start.Add(d - 1))
		for i, s := range r.end {
			if limits[i] == d && s.Err() != nil {
				r.t.Fatalf("early end %v", s.Err())
			}
		}
		r.advanceCut(start.Add(d))
		for i, s := range r.end {
			if d == cutHandshake && kinds[i] == CloseIdle && s.state == StateSuspended {
				limits[i], kinds[i] = cutHandshake+cutGrace, CloseResumeTimeout
			}
			if limits[i] == d && (s.Err() == nil || s.Err().Kind != kinds[i]) {
				r.t.Fatalf("side %d at %d: %v, want %d", i, d, s.Err(), kinds[i])
			}
		}
	}
	// Total ACK wait or read drain, close handoff and linger.
	r.advanceCut(r.now.Add(cutIdle + 2*(2*Second)))
	for i, s := range r.end {
		for _, held := range r.pending[i] {
			if held != nil {
				s.WriteDone(held, 0, errCWDead, r.now)
				PutBatch(held)
			}
		}
		if s.state != StateClosed || s.Err() == nil || s.NextTimeout() != Never {
			r.t.Fatalf("side %d state %v err %v timer %d", i, s.state, s.Err(), s.NextTimeout())
		}
		switch e := s.Err(); e.Kind {
		case ClosePipesLost, CloseIdle, CloseResumeTimeout, CloseHandshakeTimeout:
		case CloseApplication:
			if e.Code != r.code {
				r.t.Fatal(e)
			}
		case CloseTransport:
			if !e.Remote || e.Code != wire.NoViablePath && e.Code != wire.ResumeTimeout {
				r.t.Fatal(e)
			}
		default:
			r.t.Fatal(e)
		}
		for _, w := range s.TakeWakes(nil) {
			w.Fire()
		}
		for _, w := range []*Signal{waits[i].open, waits[i].accept} {
			if w != nil {
				select {
				case <-w.C:
					w.Leave()
				default:
					r.t.Fatal("waiter not signalled")
				}
			}
		}
		if _, err := s.TryOpen(true, nil, nil); err == nil {
			r.t.Fatal("open after end")
		}
		if _, ok := s.TryAccept(false); ok {
			r.t.Fatal("offer after end")
		}
		m := s.Memory()
		g := s.Gauges()
		if g.BytesUnsent|g.BytesUnread|g.BytesRetained != 0 {
			r.t.Fatalf("gauges %+v", g)
		}
		if s.Gauges().StreamsActive != 0 || m.BytesUnsent|m.BytesUnread|m.BytesRetained|s.cfg.Budget.Used() != 0 {
			r.t.Fatalf("streams %d budget %d memory %+v", len(s.streams), s.cfg.Budget.Used(), m)
		}
	}
}

func (r *cutReplay) traffic() bool {
	a, b := r.end[0], r.end[1]
	k, err := a.TryOpen(true, nil, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	data := cwPayload(16385, 23)
	if n, err := a.Write(k, data, true); err != nil || n != len(data) {
		r.t.Fatalf("write %d %v", n, err)
	}
	reader := cwReader{m: r.cwSim, i: 1}
	for len(reader.got) < len(data) {
		if !r.move() {
			return false
		}
		before := len(reader.got)
		reader.read()
		if len(reader.got) == before {
			r.t.Fatal("stalled before fault")
		}
	}
	if !bytes.Equal(reader.got, data) {
		r.t.Fatal("corrupt stream")
	}
	if _, err := b.Write(reader.st, []byte("answer"), true); err != nil {
		r.t.Fatal(err)
	}
	uni, err := b.TryOpen(false, nil, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, err := b.Write(uni, []byte("stop"), false); err != nil {
		r.t.Fatal(err)
	}
	if !r.move() {
		return false
	}
	in, ok := a.TryAccept(false)
	if !ok {
		r.t.Fatal("missing uni")
	}
	a.Stop(in, 42)
	reset, err := a.TryOpen(false, nil, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	a.Reset(reset, 42)
	if err := a.TrySendDatagram(nil, 0, []byte("packet"), DatagramOptions{}, r.now); err != nil {
		r.t.Fatal(err)
	}
	if !r.move() {
		return false
	}
	if d, ok := b.RecvDatagram(); !ok || string(d) != "packet" {
		r.t.Fatal("missing packet")
	}
	a.Shutdown(42, nil)
	return r.move()
}

// Join flights are framed outside the record reader. Feed partial
// prefixes to the corresponding decoder, then end its carrier.
func (r *cutReplay) flight(from int, data []byte, incomplete func([]byte) bool) bool {
	for _, write := range []bool{true, false} {
		if r.hit {
			return true
		}
		r.trace = append(r.trace, cutStep{r.second, from, len(data), write, true, false})
		if r.mode == "" || r.at != len(r.trace) {
			continue
		}
		if r.single && r.target == 0 {
			return !r.checkpoint(r.second)
		}
		if r.prefix > 0 {
			if !incomplete(data[:r.prefix]) {
				r.t.Fatal("accepted incomplete join")
			}
			r.prefix = 0
		}
		// A pre-attachment failure belongs to the join driver. Its
		// cancellation releases the local attempt, never the session.
		if r.mode == "reset" || r.mode == "eof" || r.mode == "half" {
			r.end[0].FailJoin(r.second, errCWDead)
		}
		return !r.checkpoint(r.second)
	}
	return true
}

func (r *cutReplay) joinSteps() bool {
	a, b := r.end[0], r.end[1]
	id, res, err := a.AddPipe(JoinOptions{In: r.info, Out: r.info, Dir: 2})
	if err != nil || res != AddPipeOK {
		r.t.Fatalf("add %v %v", res, err)
	}
	r.second = id
	if _, ready, err := a.JoinPrepare(id, NewSignal()); !ready || err != nil {
		r.t.Fatalf("prepare %v %v", ready, err)
	}
	plan := new(JoinWrite)
	hello, _, err := a.JoinHello(id, FramingBytes, 0, plan)
	if err != nil {
		r.t.Fatal(err)
	}
	if !r.flight(0, hello, func(data []byte) bool {
		_, _, err := join.ParseHelloExact(data, join.Stream)
		return errors.Is(err, join.ErrIncomplete)
	}) {
		return false
	}
	h, _, err := join.ParseHelloExact(hello, join.Stream)
	if err != nil {
		r.t.Fatal(err)
	}
	pj, jr := b.OpenHello(h, FramingBytes, nil)
	if jr != JoinAccepted {
		r.t.Fatal("open hello", jr)
	}
	carrier := Carrier{HasIn: true, HasOut: true, In: r.info, Out: r.info}
	reply, jr, _ := b.ClaimHello(pj, carrier, 0, len(hello), plan)
	if jr != JoinAccepted {
		r.t.Fatal("claim hello", jr)
	}
	if !r.flight(1, reply, func(data []byte) bool { return a.VerifyReply(id, data, r.now).Status == JoinMore }) {
		b.DropPeerJoin(pj)
		return false
	}
	if a.VerifyReply(id, reply, r.now).Status != JoinProven {
		r.t.Fatal("reply")
	}
	confirm, _, err := a.JoinConfirm(id, 0, plan)
	if err != nil || a.ActivateJoin(id, HandshakePayment{}) != JoinAccepted {
		r.t.Fatal("confirm", err)
	}
	if !r.flight(0, confirm, func(data []byte) bool { _, _, done, err := pj.ReadConfirm(data); return !done && err == nil }) {
		b.DropPeerJoin(pj)
		return false
	}
	if _, _, done, err := pj.ReadConfirm(confirm); !done || err != nil {
		r.t.Fatal("read confirm", err)
	}
	if b.ConfirmJoin(pj, carrier) != JoinAccepted {
		r.t.Fatal("attach")
	}
	return true
}

func (r *cutReplay) runScript(script string) {
	if r.checkpoint(0) || !r.move() {
		return
	}
	r.short = false
	a, b := r.end[0], r.end[1]
	switch script {
	case "traffic":
		if !r.traffic() {
			return
		}
	case "multi", "resume":
		if script == "resume" {
			r.fail(0)
		}
		r.flightInProgress = true
		if !r.joinSteps() {
			return
		}
		r.flightInProgress = false
		if r.hit {
			r.survive()
			r.settle()
			return
		}
		if !r.move() {
			return
		}
		st, err := a.TryOpen(true, nil, nil)
		if err != nil {
			r.t.Fatal(err)
		}
		// Exercise interruption within full chunks on both measured pipes.
		if script == "multi" {
			a.workProbe = &workProbe{service: func(_ *Pipe, now Time) serviceReading {
				return exactService(now, 2e6, Millisecond)
			}}
		}
		r.original = cwPayload(16384, 33)
		r.transferring = true
		r.unfinished = st
		for offset := 0; offset < len(r.original); offset += 8192 {
			if offset != 0 {
				if script == "multi" {
					standby := true
					if err := a.SetPipe(0, PipeSettings{SendStandby: &standby}); err != nil {
						r.t.Fatal(err)
					}
				}
				r.unfinished = nil
			}
			if n, err := a.Write(st, r.original[offset:offset+8192], offset != 0); n != 8192 || err != nil {
				r.t.Fatalf("send %d: %v", n, err)
			}
			if !r.move() {
				return
			}
		}
		r.transferring = false
		if script == "multi" {
			if err := a.RemovePipe(r.second, true); err != nil {
				r.t.Fatal(err)
			}
			if !r.move() {
				return
			}
		}
	case "abort":
		// Abort uses the immediate core close, skipping the driver flush.
		st, err := a.TryOpen(true, nil, nil)
		if err != nil {
			r.t.Fatal(err)
		}
		if _, err = a.Write(st, []byte("pending"), false); err != nil {
			r.t.Fatal(err)
		}
	case "peer":
		st, err := b.TryOpen(false, nil, nil)
		if err != nil {
			r.t.Fatal(err)
		}
		if _, err := b.Write(st, []byte("offer"), true); err != nil {
			r.t.Fatal(err)
		}
		if !r.move() {
			return
		}
	}
	r.short = true
	if script != "peer" {
		a.Close(r.code, nil)
	}
	if script == "peer" || script == "together" {
		b.Close(r.code, nil)
	}
	if !r.move() {
		return
	}
	if script == "peer" {
		st, ok := a.TryAccept(false)
		if !ok {
			r.t.Fatal("close discarded offer")
		}
		buf := make([]byte, 5)
		if n, fin, err := a.Read(st, buf); n != 5 || err != nil || !fin || string(buf) != "offer" {
			r.t.Fatalf("drain %d %t %v", n, fin, err)
		}
	}
	for range 4 {
		r.now = r.now.Add(2 * Second)
		for _, s := range r.end {
			s.HandleTimeout(r.now)
		}
		if !r.move() {
			return
		}
	}
	r.settle()
}

func TestEveryCarrierStep(t *testing.T) {
	skipUnderRace(t)
	for _, script := range []string{"traffic", "peer", "together", "abort", "multi", "resume"} {
		t.Run(script, func(t *testing.T) {
			var current interruption
			t.Cleanup(func() {
				if t.Failed() {
					t.Logf("Go %s %+v", script, current)
				}
			})
			clean := newCutReplay(t, script, interruption{})
			clean.runScript(script)
			if script == "multi" {
				for _, id := range []uint64{0, clean.second} {
					if !slices.ContainsFunc(clean.trace, func(s cutStep) bool {
						return s.transferring && s.write && s.from == 0 && s.pipe == id && s.size >= packetBytes
					}) {
						t.Fatalf("pipe %d carried no chunk: %v", id, clean.trace)
					}
				}
			}
			firstJoin := 1 + slices.IndexFunc(clean.trace, func(s cutStep) bool { return s.pipe != 0 })
			count := 0
			for at := 0; at <= len(clean.trace); at++ {
				var step cutStep
				if at > 0 {
					step = clean.trace[at-1]
				}
				for from := range 2 {
					positions := 1
					if step.write && step.from == from {
						positions = step.size
						if !step.short {
							positions = min(positions, 2)
						}
					}
					for prefix := range positions {
						for _, mode := range []string{"eof", "reset", "half", "sink", "block", "one-way"} {
							for index, target := range []uint64{0, 0, clean.second} {
								single := index != 0
								if single && (script != "multi" || at < firstJoin || prefix > 0 && target != step.pipe) {
									continue
								}
								cut := interruption{mode, at, from, prefix, single, target}
								r := newCutReplay(t, script, cut)
								current = cut
								r.runScript(script)
								if !r.hit || !slices.Equal(clean.trace[:at], r.trace) {
									t.Fatalf("replay diverged %v %v", clean.trace[:at], r.trace)
								}
								count++
							}
						}
					}
				}
			}
			t.Logf("Go %s steps=%d cuts=%d", script, len(clean.trace), count)
		})
	}
}

// One carrier accepts the close, another never takes a byte. Exercise
// both an unavailable writer and one holding an outstanding batch.
func TestCutCloseHandoff(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(map[bool]string{false: "Go/multi/close/pipe1/out/block-before-poll", true: "Go/multi/close/pipe1/out/block-write"}[queued], func(t *testing.T) {
			r := newCutReplay(t, "multi", interruption{})
			if !r.move() || !r.joinSteps() || !r.move() {
				t.Fatal("join")
			}
			s := r.end[0]
			for _, p := range s.pipes {
				p.rtt().has, p.rtt().smoothed = true, 700*Millisecond
			}
			s.Close(42, nil)
			if s.lingerTimeout() != 2*Second {
				t.Fatal(s.lingerTimeout())
			}
			done := GetBatch()
			defer PutBatch(done)
			if !s.PollTransmit(0, 0, done, DefaultBatch, r.now) {
				t.Fatal("missing close")
			}
			s.WriteDone(done, done.Len(), nil, r.now)
			if queued {
				held := GetBatch()
				defer PutBatch(held)
				if !s.PollTransmit(r.second, 0, held, DefaultBatch, r.now) {
					t.Fatal("missing second close")
				}
				defer func() { s.WriteDone(held, 0, errCWDead, s.now) }()
			}
			due := r.now.Add(Second)
			s.HandleTimeout(due - 1)
			if s.CloseHandedOff() || s.state != StateClosing {
				t.Fatal("early handoff")
			}
			s.HandleTimeout(due)
			actions := s.TakeActions(nil)
			if !s.CloseHandedOff() || s.state != StateClosing || !slices.ContainsFunc(actions, func(a Action) bool { return a.Kind == ActAbort && a.Pipe == r.second }) || slices.ContainsFunc(actions, func(a Action) bool { return a.Kind == ActAbort && a.Pipe == 0 }) {
				t.Fatalf("handoff %v %v", s.state, actions)
			}
			end := due.Add(2 * Second)
			s.HandleTimeout(end - 1)
			if s.state != StateClosing {
				t.Fatal("short linger")
			}
			s.HandleTimeout(end)
			if s.state != StateClosed || s.Err().Code != 42 || s.NextTimeout() != Never {
				t.Fatal("linger", s.state, s.Err())
			}
		})
	}
}

func TestCutLaneZeroHandoff(t *testing.T) {
	r := newCutReplay(t, "traffic", interruption{})
	if !r.move() {
		t.Fatal("establish")
	}
	s := r.end[0]
	p := s.pipe(0)
	if p == nil {
		t.Fatal("no bootstrap pipe")
	}
	p.out.lanes = append(p.out.lanes, &outLane{lane: 1, info: r.info, confirmed: true})
	s.Close(42, nil)
	at := r.now.Add(Second)
	s.HandleTimeout(at - 1)
	if s.state != StateClosing || s.CloseHandedOff() {
		t.Fatal("Go lanes step=close pipe=0 outbound block: early")
	}
	s.HandleTimeout(at)
	if s.state != StateClosed || s.NextTimeout() != Never {
		t.Fatal("Go lanes step=close pipe=0 outbound block: late")
	}
}
