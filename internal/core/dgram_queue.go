package core

import (
	"math"

	"github.com/zmuxio/zmux-go/shaping"
)

// datagramWaits accounts a Flow's queue in constant time per arrival and
// departure. A hold charges every waiting member for the same interval, so
// the Flow keeps one clock of held time and a member records only where on
// that clock its own account begins.
type datagramWaits struct {
	clock    Duration // time the Flow spent held, closed holds only
	from     Time     // start of the current hold
	due      Time     // earliest deadline among the members it charges
	waiting  int      // members charged by a hold
	sampled  int      // leading members whose eligibility was determined
	front    int      // leading members covered by their rest
	back     waitSummary
	capacity waitCapacity // what the sampled eligibility was determined with
	size     int          // largest sampled member
}

// waitSummary covers a run of queue members.
type waitSummary struct {
	deadline Time     // earliest of all
	due      Time     // earliest of those waiting
	base     Duration // the longest wait of those waiting began here
}

// queuedWait is a member's own account. spent is the time it waited, or for
// a waiting member the Flow clock at which that time was zero. rest covers
// the member and those behind it up to the end of the front.
type queuedWait struct {
	spent   Duration
	waiting bool
	rest    waitSummary
}

func emptyWaits() waitSummary {
	return waitSummary{deadline: Never, due: Never, base: math.MaxInt64}
}

func (a waitSummary) join(b waitSummary) waitSummary {
	return waitSummary{min(a.deadline, b.deadline), min(a.due, b.due), min(a.base, b.base)}
}

func (o *outDgram) waitSummary() waitSummary {
	w := emptyWaits()
	w.deadline = o.deadline
	if o.wait.waiting {
		w.due, w.base = o.deadline, o.wait.spent
	}
	return w
}

// waits covers the whole queue.
func (f *datagramFlow) waits() waitSummary {
	switch {
	case len(f.queue) == 0:
		return emptyWaits()
	case f.front == 0:
		return f.back
	case f.front == len(f.queue):
		return f.queue[0].wait.rest
	}
	return f.queue[0].wait.rest.join(f.back)
}

// sumWaits covers the whole queue by its front. A departure needs it only
// once the previous front is used up.
func (f *datagramFlow) sumWaits() {
	f.front, f.back = len(f.queue), emptyWaits()
	rest := f.back
	for i := len(f.queue) - 1; i >= 0; i-- {
		o := &f.queue[i]
		rest = rest.join(o.waitSummary())
		o.wait.rest = rest
	}
}

func (f *datagramFlow) push(o outDgram) {
	o.wait = queuedWait{}
	if len(f.queue) == 0 {
		f.back = emptyWaits()
	}
	f.back = f.back.join(o.waitSummary())
	f.queue = append(f.queue, o)
}

// pop takes out the head, whose resources the caller released.
func (f *datagramFlow) pop() {
	o := &f.queue[0]
	if o.wait.waiting {
		f.waiting--
	}
	*o = outDgram{}
	f.queue = f.queue[1:]
	f.sampled = max(f.sampled-1, 0)
	if f.front > 0 {
		f.front--
	} else {
		f.sumWaits()
	}
}

// waited is the time shaping held o, a member of f, until now.
func (f *datagramFlow) waited(o *outDgram, now Time) Duration {
	if !o.wait.waiting {
		return o.wait.spent
	}
	return f.clock - o.wait.spent + f.holding(now)
}

// holding is how long the current hold has lasted.
func (f *datagramFlow) holding(now Time) Duration {
	if f.delay.pipe == nil {
		return 0
	}
	return Duration(heldDelay(f.from, min(f.delay.end(), f.due), now))
}

// setWaiting changes o's account between holds. The caller updates the
// summaries.
func (f *datagramFlow) setWaiting(o *outDgram, waiting bool) bool {
	if o.wait.waiting == waiting {
		return false
	}
	o.wait.spent, o.wait.waiting = f.clock-o.wait.spent, waiting
	if waiting {
		f.waiting++
	} else {
		f.waiting--
	}
	return true
}

// dropDatagrams removes in one pass the members drop selects.
func (s *Session) dropDatagrams(f *datagramFlow, drop func(*outDgram) (DatagramDropReason, bool)) {
	s.settleFlowDelay(f)
	keep, sampled, head := 0, f.sampled, false
	for i := range f.queue {
		o := &f.queue[i]
		reason, dropped := drop(o)
		if !dropped {
			if keep != i {
				f.queue[keep] = *o
			}
			keep++
			continue
		}
		head = head || i == 0
		if o.wait.waiting {
			f.waiting--
		}
		if i < sampled {
			f.sampled--
		}
		s.releaseDatagram(f, o)
		s.countSendDrop(reason)
	}
	n := len(f.queue) - keep
	clear(f.queue[keep:])
	f.queue = f.queue[:keep]
	if n != 0 {
		f.sumWaits()
	}
	if head || f.pass != 0 && n != 0 {
		s.routeDatagram(f)
		s.checkNativeCapacity(f)
	} else if s.shp != nil {
		s.refreshFlowDelay(f)
	}
	if n != 0 {
		s.finishDatagramRemoval(f, n)
	}
	if keep == 0 {
		s.dg.deactivate(f)
	}
}

// releaseDatagram gives back what o holds as it leaves f's queue.
func (s *Session) releaseDatagram(f *datagramFlow, o *outDgram) {
	if o.reserved != nil {
		r := shaping.ReasonCancelled
		if o.deadline <= s.now {
			r = shaping.ReasonApplicationExpired
		}
		o.reserved.cancelNative(r)
	}
	o.data.unref()
	o.handoff.datagramDone(false)
	f.bytes -= o.n
	s.dg.sendBytes -= o.n
	s.dg.sendCount--
}
