package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// A single serializer serves the connection. Only the receive FIFOs
// impose order. The connection window covers all outstanding lane data.
type netLane struct {
	pending  [][]byte
	offset   int
	unsent   uint64
	arrivals []simMsg
	last     Time
	payload  uint64
	attached bool
	acked    bool
}

type netEnd struct {
	simEnd
	lanes                 []netLane
	conn                  any
	turn, writer, sending int
	rate                  float64
	packetEnd             Time
	delivered             uint64
	report                bool
	stall                 *netStall
}

// Advance in packet turns across all lanes. Materialize only
// packets started by now, so newly enqueued lanes can join the next turn.
func (e *netEnd) advance(now Time) {
	l := e.out
	for l.free < now {
		for range e.lanes {
			e.turn = (e.turn + 1) % len(e.lanes)
			if len(e.lanes[e.turn].pending) > 0 {
				break
			}
		}
		i := e.turn
		if len(e.lanes[i].pending) == 0 {
			l.free = now
			return
		}
		q := &e.lanes[i]
		data := q.pending[0]
		size := min(1448, len(data)-q.offset)
		e.sending, e.rate = i, l.rate
		l.free = l.free.Add(Duration(float64(size) * 1e9 / l.rate))
		e.packetEnd = l.free
		q.unsent -= uint64(size)
		q.offset += size
		if q.offset == len(data) {
			at := l.free.Add(l.delay + l.impairment(len(data)))
			if e.stall != nil && q.payload > 0 {
				at = e.stall.delay(i, at)
			}
			q.last = max(q.last, at)
			q.arrivals = append(q.arrivals, simMsg{data: data, at: q.last})
			q.pending[0] = nil
			q.pending = q.pending[1:]
			q.offset = 0
		}
	}
}

func (e *netEnd) unsent(i int, now Time) uint64 {
	n := e.lanes[i].unsent
	if i == e.sending && e.packetEnd > now {
		n += uint64(float64(e.packetEnd.Sub(now)) * e.rate / 1e9)
	}
	return n
}

func (e *netEnd) queued(now Time) uint64 {
	if e.lanes == nil {
		return uint64(e.out.queued(now))
	}
	var n uint64
	for i := range e.lanes {
		n += e.unsent(i, now)
	}
	return n
}

func (e *netEnd) nextEvent(now Time) Time {
	l := e.out
	next := e.wake
	if next <= now {
		next = Never
	}
	if e.lanes == nil {
		if len(l.q) > 0 {
			next = min(next, l.q[0].at)
		}
		return next
	}
	for i := range e.lanes {
		q := &e.lanes[i]
		if len(q.arrivals) > 0 {
			next = min(next, q.arrivals[0].at)
		}
		if len(q.pending) > 0 {
			// Visit the serializer before any new arrival can be due.
			next = min(next, max(l.free, now).Add(l.delay))
		}
	}
	return next
}

// An ACK can return on any pipe.
func (f *netFabric) noteLaneAcks(direction int, frame *wire.Frame) {
	it := frame.Iter()
	for entry, ok := it.Next(); ok; entry, ok = it.Next() {
		if entry.Lane == 0 || entry.Position == 0 {
			continue
		}
		for k, id := range f.ids {
			if id == entry.PipeID && f.live[k] {
				lanes := f.ends[direction][k].lanes
				if entry.Lane >= uint64(len(lanes)) {
					f.t.Fatalf("ACK for unknown lane %d", entry.Lane)
				}
				lanes[entry.Lane].acked = true
			}
		}
	}
}

func (f *netFabric) deliver(direction, j int, now Time, sc simCfg) {
	t, e, peer := f.t, &f.ends[direction^1][j], &f.ends[direction][j]
	if e.lanes == nil {
		peer.deliver(now, e.out, sc)
		return
	}
	e.advance(now)
	for i := range e.lanes {
		q := &e.lanes[i]
		for len(q.arrivals) > 0 && q.arrivals[0].at <= now {
			msg := q.arrivals[0].data
			q.arrivals[0] = simMsg{}
			q.arrivals = q.arrivals[1:]
			for rec := msg; len(rec) > 0; {
				var frame wire.Frame
				n, err := wire.DecodeFrameWith(wire.Parts{Head: rec}, &frame, peer.s.syntax())
				if err != nil {
					t.Fatal(err)
				}
				if !q.attached {
					if frame.Kind != wire.KindPipeLane || frame.PipeID != e.pipe || frame.Lane != uint64(i) || !peer.s.LaneKeyMatches(frame.LaneKey) ||
						!peer.s.AcceptLane(e.conn, e.pipe, uint64(i), peer.info) {
						t.Fatalf("invalid lane opener %d/%d", e.pipe, i)
					}
					q.attached = true
				}
				if frame.Kind == wire.KindPipeAck {
					f.noteLaneAcks(direction, &frame)
				}
				if frame.Kind == wire.KindStream && frame.StreamID&2 != 0 {
					q.payload += uint64(frame.DataLen())
					if h := e.stall; h != nil && h.lane != 0 && now >= h.from && now < h.until && i > 0 && i != h.lane {
						h.bypass += uint64(frame.DataLen())
					}
					e.delivered += uint64(frame.DataLen())
				}
				rec = rec[n:]
			}
			receiveMessageTest(peer.s, e.pipe, uint64(i), msg, now)
			if h := peer.stall; h != nil {
				h.observe(peer.s.pipe(peer.pipe), now)
			}
		}
	}
}

func (e *netEnd) write(t *testing.T, now Time, sc simCfg) {
	t.Helper()
	if e.lanes == nil {
		if err := e.flush(now, sc); err != nil {
			t.Fatal(err)
		}
		return
	}
	e.wake = Never
	s, id := e.s, e.pipe
	if e.report {
		for i := range e.lanes {
			s.SetCarrierUnsent(id, uint64(i), e.unsent(i, now), now)
		}
	}
	for range 1000 {
		wrote := false
		first := e.writer
		for k := range e.lanes {
			i := 0
			if k > 0 {
				i = 1 + (first+k-1)%(len(e.lanes)-1)
			}
			lane := uint64(i)
			if sc.lowat > 0 {
				limit := max(uint64(sc.lowat), s.lowWaterEstimate(s.pipe(id)))
				q := e.queued(now)
				d := nonNil(s.pipe(id)).out
				if i == 0 || d.lane(lane).laneFirst || d.isCopy(d.lane(lane)) {
					q = e.unsent(i, now)
				}
				ready := q < limit
				s.SetWritable(id, lane, ready, now)
				if !ready {
					at := now
					if e.out.free > e.packetEnd {
						at = max(now, e.out.free)
					}
					e.wake = min(e.wake, at.Add(1+Duration(float64(q-limit+1)*1e9/e.out.rate)))
					continue
				}
			}
			if !s.WantsWrite(id, lane) {
				continue
			}
			b := GetBatch()
			if !s.PollTransmit(id, lane, b, DefaultBatch, now) {
				PutBatch(b)
				continue
			}
			q := &e.lanes[i]
			for _, rec := range b.Messages() {
				q.pending = append(q.pending, append([]byte(nil), rec...))
				q.unsent += uint64(len(rec))
				e.out.bytes += uint64(len(rec))
			}
			s.WriteDone(b, b.Len(), nil, now)
			PutBatch(b)
			if e.report {
				s.SetCarrierUnsent(id, lane, e.unsent(i, now), now)
			}
			if i > 0 {
				e.writer = i
			}
			wrote = true
		}
		if !wrote {
			return
		}
	}
	t.Fatal("lane writer spins")
}
