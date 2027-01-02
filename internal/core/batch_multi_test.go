package core

import (
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/recordtest"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// lenShaper plans every record with MaxLen; from record delayAt on (when
// set) the plan carries a delay.
type lenShaper struct {
	maxLen  int
	delayAt uint64
	delay   time.Duration
	plans   int
}

func (l *lenShaper) Capabilities() shaping.Caps { return shaping.CapPlan }
func (l *lenShaper) BeginRecords() shaping.RecordCursor {
	return recordtest.Begin(l, (*lenShaper).sample)
}
func (l *lenShaper) sample(v *shaping.RecordView, p *shaping.RecordPlan) {
	l.plans++
	p.MaxLen = l.maxLen
	if l.delay > 0 && v.Seq >= l.delayAt {
		p.Delay = l.delay
	}
}
func (l *lenShaper) OnEvent(_ *shaping.Event, _ *shaping.Effects) {}

func multiSession(t *testing.T, recMax uint64, data int) (*Session, *Pipe) {
	t.Helper()
	s, p := channelSession(t, nil, false)
	s.peerMaxRecord = recMax
	s.peer.MaxStreamDataBidiRem = 1 << 30
	s.loc[0].limit = 10
	s.conn.sendMax = 1 << 30
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, data), false); err != nil {
		t.Fatal(err)
	}
	return s, p
}

func sum(xs []int) int {
	n := 0
	for _, x := range xs {
		n += x
	}
	return n
}

// Unshaped small records: one batch carries records up to the batch's
// record bound, each full but the last; the stream's bytes all follow in
// order over later batches.
func TestBatchManyRecordsUnshaped(t *testing.T) {
	const recMax, total = 1000, 200 << 10
	s, p := multiSession(t, recMax, total)
	now := Time(Second)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
		t.Fatal("nothing sent")
	}
	recs := recordData(t, b)
	if len(recs) < 2 {
		t.Fatalf("%d records in the batch, want many", len(recs))
	}
	if b.Len() < batchRecBound-recMax-8 || b.Len() > batchRecBound {
		t.Fatalf("batch of %d bytes, want about %d", b.Len(), batchRecBound)
	}
	for i, r := range b.recs {
		if i < len(b.recs)-1 && r.size < recMax-8 {
			t.Fatalf("record %d of %d bytes, want full %d", i, r.size, recMax)
		}
	}
	got := sum(recs)
	s.WriteDone(b, b.Len(), nil, now)
	for got < total {
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
			t.Fatalf("stalled at %d of %d", got, total)
		}
		got += sum(recordData(t, b))
		s.WriteDone(b, b.Len(), nil, now)
	}
	if got != total {
		t.Fatalf("%d bytes sent, want %d", got, total)
	}
}

// Full-size records keep one record per batch: the bound starts no
// second 64 KiB record.
func TestBatchFullRecordAlone(t *testing.T) {
	s, p := multiSession(t, 65535, 1<<20)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, Time(Second)) {
		t.Fatal("nothing sent")
	}
	if n := len(b.recs); n != 1 {
		t.Fatalf("%d records, want 1", n)
	}
}

// Shaped records: each record is planned on its own and honours its
// MaxLen; one batch carries many of them.
func TestBatchManyRecordsShaped(t *testing.T) {
	s, p := multiSession(t, 65535, 64<<10)
	sh := &lenShaper{maxLen: 300}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return sh })
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, Time(Second)) {
		t.Fatal("nothing sent")
	}
	if len(b.recs) < 100 {
		t.Fatalf("%d records in the batch, want >= 100", len(b.recs))
	}
	for i, r := range b.recs {
		if wireOf(r.size, true, 0) > 300 {
			t.Fatalf("record %d of %d frame bytes beyond MaxLen 300", i, r.size)
		}
	}
	if sh.plans < len(b.recs) || sh.plans > len(b.recs)+1 {
		t.Fatalf("%d plans for %d records", sh.plans, len(b.recs))
	}
	s.WriteDone(b, b.Len(), nil, Time(Second))
}

// A delayed plan ends the batch: the records before it go, the delayed
// one waits for its delay and then goes in the next batch.
func TestBatchDelayedRecordEndsBatch(t *testing.T) {
	s, p := multiSession(t, 65535, 16<<10)
	const at = 5
	sh := &lenShaper{maxLen: 400, delayAt: at, delay: 10 * time.Millisecond}
	s.SetShaper(func(uint64, uint8, int) shaping.Shaper { return sh })
	now := Time(Second)
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
		t.Fatal("nothing sent")
	}
	if n := len(b.recs); n != at {
		t.Fatalf("%d records before the delayed one, want %d", n, at)
	}
	s.WriteDone(b, b.Len(), nil, now)
	if s.PollTransmit(p.id, 0, b, DefaultBatch, now) {
		t.Fatal("the delayed record went early")
	}
	due := now.Add(10 * Millisecond)
	s.HandleTimeout(due)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, due) {
		t.Fatal("nothing sent after the delay")
	}
	// Every later record carries a delay too: one record per batch.
	if n := len(b.recs); n != 1 {
		t.Fatalf("%d records after the delay, want 1", n)
	}
	s.WriteDone(b, b.Len(), nil, due)
}

// Control frames go ahead of the data records, in the first record.
func TestBatchControlFirst(t *testing.T) {
	s, p := multiSession(t, 1000, 20<<10)
	s.pend.maxData, s.pend.forceMaxData = true, true
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(p.id, 0, b, DefaultBatch, Time(Second)) {
		t.Fatal("nothing sent")
	}
	recs := batchFrames(t, b)
	if len(recs) < 2 || recs[0][0] != wire.KindMaxData {
		t.Fatalf("records %v: MAX_DATA not first", recs[:min(len(recs), 2)])
	}
	for _, r := range recs[1:] {
		for _, k := range r {
			if k != wire.KindStream {
				t.Fatalf("records %v: control after data", recs)
			}
		}
	}
}

// The limiter's room, not one record, bounds the data across all the records of a batch.
func TestBatchDataRoomAcrossRecords(t *testing.T) {
	s, p := multiSession(t, 1000, 20<<10)
	var w recWriter
	b := GetBatch()
	defer PutBatch(b)
	w.init(b, FramingBytes, 1000, DefaultBatch)
	w.dataRoom = 2500
	s.writeData(&w, p, p.out.lane(0))
	w.end()
	// What is left below a packet waits.
	if got := sum(recordData(t, b)); got > 2500 || got <= 2500-packetBytes || len(b.recs) < 2 {
		t.Fatalf("%d data bytes in %d records, want 2500 less at most a packet", got, len(b.recs))
	}
	b.release()
}

// A bounded multi-stream carrier can packetize the whole write. A socket
// low-water mark alone still leaves later requests behind that write.
func TestMultipathFirstBatch(t *testing.T) {
	bounded := CarrierInfo{LowWater: true, BatchBound: true, Lanes: true}
	for _, tc := range []struct {
		name            string
		info            CarrierInfo
		lane            uint64
		measured, whole bool
	}{
		{"tcp", CarrierInfo{LowWater: true}, 0, false, false},
		{"bounded single stream", CarrierInfo{LowWater: true, BatchBound: true}, 0, false, false},
		{"unbounded lanes", CarrierInfo{Lanes: true}, 0, false, false},
		{"bootstrap", bounded, 0, false, true},
		{"data lane", bounded, 1, false, true},
		{"measured slow", bounded, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newCWSim(t, cwMPConfigs(), tc.info, 200*Millisecond)
			m.established()
			s := m.end[0]
			p := s.pipes[0]
			if tc.lane != 0 {
				p.out.lanes = append(p.out.lanes, &outLane{lane: tc.lane, confirmed: true, info: CarrierInfo{Lanes: true}})
			}
			if tc.measured {
				p.path().setRate(s.now, 1000, true)
			}
			if _, ok := s.rateOf(p); ok != tc.measured {
				t.Fatalf("rate available: %v", ok)
			}
			const payload = 12 << 10
			st := laneStream(t, s, payload)
			defer s.Release(st)
			b := GetBatch()
			defer PutBatch(b)
			if !s.PollTransmit(0, tc.lane, b, DefaultBatch, s.now) {
				t.Fatal("no first write")
			}
			n := b.Len()
			s.WriteDone(b, n, nil, s.now)
			sent := streamApplicationBytes(st, 0, st.snd.sent)
			if tc.whole && sent != payload {
				t.Fatalf("split first write after %d of %d bytes", sent, payload)
			}
			if !tc.whole && (sent == 0 || n > 4<<10) {
				t.Fatalf("first write: %d bytes including %d data", n, sent)
			}
		})
	}
}
