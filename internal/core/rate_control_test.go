package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// While the limiter holds stream data, control still passes. A few control
// bytes acknowledged after the peer's ACK Delay are no measure of the path:
// taken for a bottleneck sample once the older maximum aged out, they pulled
// R_p to about 1 kB/s and the limiter then held the pipe for seconds a chunk.
func TestRateIgnoresControlSentWhileHeld(t *testing.T) {
	const (
		peak  = 64e6
		chunk = 16 << 10
		delay = 25 * Millisecond
	)
	setup := func() (*Pipe, func(n uint64, data bool, at Time), func(at Time)) {
		s := capacitySession()
		a, p := newAckState(s), s.pipes[0]
		s.ack = a
		ol, e := p.out.lanes[0], &p.path().re
		measuredRate(p, peak)
		send := func(n uint64, data bool, at Time) {
			rec := recMark{size: int(n), eliciting: true}
			if data {
				rec.paced = uint32(n)
			}
			start := ol.pos
			ol.pos += n
			w := recWriter{b: &Batch{recs: []recMark{rec}}, anyElic: true, framing: FramingRecords}
			a.onSent(p, ol, start, &w, at, 0)
		}
		ack := func(at Time) {
			ol.acked = ol.pos
			a.advanced(p, ol, wire.AckEntry{Position: ol.pos}, at)
		}
		// Chunks acknowledged within one clock tick give no sample, but end
		// round trips without replacing the slope.
		for range RateRounds + 2 {
			send(chunk, true, 0)
			ack(0)
		}
		if e.value() != peak {
			t.Fatalf("R_p %v before the control write", e.value())
		}
		return p, send, ack
	}

	p, send, ack := setup()
	send(23, false, 0)
	send(20, false, 0) // behind control only
	ack(Time(delay))
	if got := p.path().re.value(); got != peak {
		t.Errorf("R_p %v after control alone, want %v", got, peak)
	}

	// Control behind a single data write still supplies no slope.
	p, send, ack = setup()
	send(chunk, true, 0)
	send(23, false, 0)
	ack(Time(delay))
	if got := p.path().re.value(); got != peak {
		t.Errorf("R_p %v after a held chunk, want %v", got, peak)
	}
}
