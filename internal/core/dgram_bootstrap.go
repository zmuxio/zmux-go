package core

import (
	"errors"

	"github.com/zmuxio/zmux-go/varint"
)

// resolveDatagrams runs at the exchange commit. Original admissions, payload
// ownership, deadlines and queue order survive negotiation. Remove every
// incompatible entry, including those behind a valid head, before routing.
func (s *Session) resolveDatagrams() {
	d := s.dg
	if d == nil {
		return
	}
	for i := 0; i < len(d.active); {
		f := d.active[i]
		st := f.stream
		s.dropDatagrams(f, func(o *outDgram) (DatagramDropReason, bool) {
			switch {
			case o.deadline <= s.now:
				return DatagramDropDeadline, true
			case st != nil && st.cancelled:
				return DatagramDropFlowClosed, true
			case s.peerMaxDgram == 0 || st != nil && (!s.feat.Family || !st.bidi):
				return DatagramDropNotNegotiated, true
			case o.opts.Carrier == DatagramRequireNative && !s.feat.CarrierDatagrams:
				return DatagramDropNoNativePath, true
			case !s.provisionalDatagramFits(o):
				return DatagramDropTooLarge, true
			case !s.feat.Family:
				o.data.head = nil // opaque QMux payload
			}
			return "", false
		})
		if len(f.queue) == 0 {
			continue
		}
		if st != nil && !s.activateDatagramStream(f) {
			continue
		}
		i++
	}
}

func (s *Session) activateDatagramStream(f *datagramFlow) bool {
	st := f.stream
	if st.idSet {
		f.bindID()
		return true
	}
	if _, err := s.PinID(st); errors.Is(err, ErrStreamLimit) {
		// The scheduler will allocate the identifier when credit arrives.
		st.openWant = true
		s.becomeSend(st)
	} else if err != nil {
		s.dropDatagrams(f, func(*outDgram) (DatagramDropReason, bool) { return DatagramDropFlowClosed, true })
		return false
	}
	return true
}

func (s *Session) provisionalDatagramFits(o *outDgram) bool {
	flow := 1
	if st := o.st; st != nil {
		id := st.id
		if !st.idSet {
			id = streamID(s.loc[typeIndex(st.bidi)].next, st.bidi, s.role == RoleResponder)
		}
		if id >= varint.MaxVarint {
			return false
		}
		flow = varint.SizeVarint(id+1) + len(o.data.head) - 2*datagramVarintRoom
	}
	return o.n <= s.MaxDatagramPayload(flow) && (!s.feat.Family || uint64(1+flow+s.datagramSequenceWidth()+o.n) <= s.peerMaxDgram)
}

// bindStreamID consumes the reserved Flow field of datagrams queued before
// this stream had an ID. Keep the Context and payload at their original
// addresses, with eight bytes left for the dispatch sequence.
func (f *datagramFlow) bindID() {
	id := f.stream.id + 1
	start := datagramVarintRoom - varint.SizeVarint(id)
	for i := range f.queue {
		o := &f.queue[i]
		head := o.data.head[start:]
		o.data.head = varint.AppendVarint(head[:datagramVarintRoom], id)[:len(head)]
	}
}
