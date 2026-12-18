package core

import (
	"math"
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// Packet egress representations used by the stream policy.
const (
	PacketEgressNative uint8 = 1 << iota
	PacketEgressRecord
	PacketEgressCapsule
)

type PacketEgressCandidate struct {
	Pipe             uint64
	Forms            uint8
	RecordMaxPayload int
}

// PacketEgressPolicy is owned by the session and immutable after installation.
type PacketEgressPolicy struct {
	Candidates []PacketEgressCandidate
	MaxPayload int
}

// PacketEgressSelection retains the exact policy, pipe and representation
// admitted by the owner. A queued packet can lose eligibility before dispatch.
type PacketEgressSelection struct {
	policy    *PacketEgressPolicy
	pipe      *Pipe
	form      uint8
	recordMax int
}

func (g PacketEgressSelection) Guarded() bool { return g.policy != nil }

func (s *Session) HasPacketEgressPolicy(st *Stream) bool { return st.optional().packetEgress != nil }

func (s *Session) SetPacketEgressPolicy(st *Stream, policy *PacketEgressPolicy) error {
	if !st.bidi {
		return ErrInvalid
	}
	if s.err != nil {
		return s.err
	}
	if st.appReleased() {
		return &StreamError{Kind: StreamClosedLocally, StreamID: st.id}
	}
	st.x().packetEgress = policy
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			for i, o := range slices.Backward(f.queue) {
				if o.egress.Guarded() && o.egress.policy != policy {
					s.dropDatagramAt(f, i, DatagramDropNoEligiblePath)
				}
			}
		}
	}
	if pq := st.optional().pkt; pq != nil {
		for i, e := range slices.Backward(pq.q) {
			if e.egress.Guarded() && e.egress.policy != policy {
				s.dropCapsule(pq, i, DatagramDropNoEligiblePath, nil)
			}
		}
		s.packetDue(pq)
	}
	return nil
}

// packetPathMax uses structural capacity. A negative result means that
// the representation is unavailable. DATAGRAM results include its Flow, Context
// and sequence, so each request subtracts its prefix separately.
func (s *Session) packetPathMax(p *Pipe, form uint8) int {
	switch form {
	case PacketEgressNative:
		c := s.channelOf(p)
		if c.Limit <= 0 || s.peerMaxDgram == 0 {
			return -1
		}
		return min(max(0, c.Limit-wire.ChannelDatagramLen(c.HasID, c.ID, 0)), int(s.peerMaxDgram)-1)
	case PacketEgressRecord:
		if !s.recordDatagramFits(p, 0) {
			return -1
		}
		return datagramDataMax(min(s.peerMaxDgram, uint64(s.recMax(p.out.lane(0)))), false)
	case PacketEgressCapsule:
		if l := p.out.lane(0); l != nil && l.confirmed && !l.shut {
			return min(math.MaxInt-24, varint.MaxVarint-8)
		}
	}
	return -1
}

func (g PacketEgressSelection) payloadMax(maxPath, packetMax int) int {
	m := min(maxPath, g.policy.MaxPayload)
	if g.form == PacketEgressRecord && g.recordMax > 0 {
		m = min(m, g.recordMax)
	}
	return min(m, packetMax)
}

func (s *Session) planPacketEgress(r DatagramRequest, plan datagramPlan, largest int) (datagramPlan, DatagramAdmission, error) {
	st := r.Stream
	allow := uint8(0)
	if s.hasPeer() && s.peerMaxDgram > 0 && s.feat.Family && st.bidi {
		allow = PacketEgressNative | PacketEgressRecord
	}
	strict := plan.options.Carrier == DatagramRequireNative
	switch {
	case strict:
		allow &= PacketEgressNative
	case r.Representation == DatagramOrCapsule:
		allow |= PacketEgressCapsule
	}
	packetMax := r.PacketMax
	if st.optional().pkt != nil {
		packetMax = min(packetMax, st.optional().pkt.maxPacket)
	}
	head := plan.prefixLen - datagramVarintRoom + s.datagramSequenceWidth()
	policy := st.optional().packetEgress
	for _, candidate := range policy.Candidates {
		p := s.pipe(candidate.Pipe)
		if !maySend(p, false) {
			continue
		}
		var mtu int
		found := false
		for _, form := range [...]uint8{PacketEgressNative, PacketEgressRecord, PacketEgressCapsule} {
			if candidate.Forms&allow&form == 0 || found && form == PacketEgressCapsule {
				continue
			}
			m := s.packetPathMax(p, form)
			if m < 0 {
				continue
			}
			if form != PacketEgressCapsule {
				m -= head
			}
			g := PacketEgressSelection{policy: policy, pipe: p, form: form, recordMax: candidate.RecordMaxPayload}
			m = g.payloadMax(m, packetMax)
			mtu, found = max(mtu, m), true
			if largest > m {
				continue
			}
			plan.egress = g
			if form == PacketEgressCapsule {
				return plan, DatagramCapsule, nil
			}
			if s.datagramExhausted() {
				return plan, DatagramRefused, s.rejectDatagram(DatagramDropSequenceExhausted)
			}
			if r.Limited {
				return plan, DatagramRefused, s.rejectDatagram(DatagramDropLimiter)
			}
			return plan, DatagramQueued, nil
		}
		if found {
			return plan, DatagramRefused, &DatagramTooLargeError{Max: mtu}
		}
	}
	return plan, DatagramRefused, s.rejectDatagram(DatagramDropNoEligiblePath)
}

func (g PacketEgressSelection) pathMax(s *Session, st *Stream, head int) int {
	if g.policy != st.optional().packetEgress || s.pipe(g.pipe.id) != g.pipe || !maySend(g.pipe, false) {
		return -1
	}
	return g.payloadMax(s.packetPathMax(g.pipe, g.form)-head, math.MaxInt)
}

func (s *Session) guardedDatagramPath(o *outDgram, writer *Pipe, shaped bool) datagramPath {
	g := o.egress
	n := s.datagramDataLen(o)
	if g.pathMax(s, o.st, n-o.n) < o.n {
		return datagramPath{}
	}
	if opening, constrained := s.datagramOpening(o.st); constrained && opening != g.pipe {
		return datagramPath{}
	}
	native := g.form == PacketEgressNative
	if !native && s.limHeld(g.pipe) {
		return datagramPath{}
	}
	path, writable := s.datagramPlacementFor(g.pipe, writer, n, native, o.deadline, shaped)
	if !writable {
		return datagramPath{}
	}
	if path.late {
		return datagramPath{late: true}
	}
	return path
}
