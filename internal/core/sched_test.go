package core

import "testing"

// newSharedCreditRig is a rig whose streams are held by session credit alone.
func newSharedCreditRig(t *testing.T, credit uint64) *creditRig {
	t.Helper()
	r := newCreditRig(t)
	r.s.conn.sendMax, r.s.loc[0].limit, r.s.peer.MaxStreamDataBidiRem = credit, 10, 1<<30
	r.s.pipes[0].out.lanes[0].info.LowWater = true // unpaced
	return r
}

func (r *creditRig) refill(n uint64) {
	r.s.conn.sendMax += n
	r.s.sched.releaseConnectionCredit()
	r.s.wakeAllWriters()
	r.drain(r.s.pipes[0])
}

// Streams that share scarce session credit take turns of a quantum however
// small the refills are: the one that used the last credit does not start a
// new turn with the next.
func TestSessionCreditTurns(t *testing.T) {
	for _, step := range []uint64{1 << 10, 4 << 10, 12 << 10, 16 << 10, 40 << 10} {
		r := newSharedCreditRig(t, 20<<10)
		s := r.s
		bulk := r.stream(1 << 20)
		r.drain(s.pipes[0])
		if !bulk.sch.connWait {
			t.Fatal("the bulk stream does not wait for session credit")
		}
		rest := []*Stream{r.stream(256 << 10), r.stream(256 << 10)}
		var refilled uint64
		for _, st := range rest {
			for st.snd.sent == 0 {
				r.refill(step)
				if refilled += step; refilled > 3*(quantum+step) {
					t.Fatalf("refills of %d: a stream waits after %d bytes of credit", step, refilled)
				}
			}
		}
		from := []uint64{bulk.snd.sent, rest[0].snd.sent, rest[1].snd.sent}
		for sum := uint64(0); sum < 480<<10; sum += step {
			r.refill(step)
		}
		var least, most uint64 = 1 << 62, 0
		for i, st := range []*Stream{bulk, rest[0], rest[1]} {
			n := st.snd.sent - from[i]
			least, most = min(least, n), max(most, n)
		}
		if most-least > 2*(quantum+step) {
			t.Fatalf("refills of %d: shares from %d to %d", step, least, most)
		}
	}
}

// A stream that waits for session credit in the middle of its turn resumes
// it ahead of those behind, so streams served one after another stay so.
func TestSessionCreditKeepsOrder(t *testing.T) {
	r := newSharedCreditRig(t, 8<<10)
	s := r.s
	first := r.stream(0)
	first.incr = false
	r.write(first, 64<<10)
	r.drain(s.pipes[0])
	second := r.stream(0)
	second.incr = false
	r.write(second, 64<<10)
	for range 14 {
		if r.refill(4 << 10); second.snd.sent != 0 {
			t.Fatalf("the second stream started after %d bytes of the first", first.snd.sent)
		}
	}
}

// A turn ends also when a stream ahead of it was passed over.
func TestRotateBehindSkipped(t *testing.T) {
	r := newSharedCreditRig(t, 1<<30)
	sc := &r.s.sched
	skipped, st, next := r.stream(100), r.stream(100), r.stream(100)
	if sc.rotate(st); sc.head[st.sch.level] != skipped || skipped.sch.next != next || next.sch.next != st {
		t.Fatal("the stream kept its place")
	}
	if sc.rotate(skipped); sc.head[st.sch.level] != next || st.sch.next != skipped {
		t.Fatal("the head did not go behind the others")
	}
}
