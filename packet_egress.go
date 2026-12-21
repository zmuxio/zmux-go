package zmux

import (
	"fmt"
	"net"
	"runtime"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// PacketEgressForms is a set of representations allowed on a candidate.
type PacketEgressForms uint8

// Packet egress representation flags.
const (
	PacketEgressNative  = PacketEgressForms(core.PacketEgressNative)  // carrier channel DATAGRAM
	PacketEgressRecord  = PacketEgressForms(core.PacketEgressRecord)  // DATAGRAM frame in a record
	PacketEgressCapsule = PacketEgressForms(core.PacketEgressCapsule) // reliable DATAGRAM capsule
)

// PacketEgressCandidate identifies an existing outgoing pipe. A capsule
// uses the pipe to establish eligibility and follows the stream's normal
// reliable scheduling.
type PacketEgressCandidate struct {
	PipeID PipeID
	Forms  PacketEgressForms
	// RecordMaxPayload optionally lowers the hop payload limit for record
	// DATAGRAMs on this candidate. Zero uses the hop limit.
	RecordMaxPayload int
}

// PacketEgressPolicy controls data packet egress on one stream. Candidates
// are visited in order. On the first structurally usable candidate, native
// takes precedence over record, and record over capsule. A size failure
// on native can use record on that candidate if allowed and large enough.
// MaxPayload is the agreed hop payload bound, excluding protocol headers.
// Zero allows only empty payloads.
type PacketEgressPolicy struct {
	Candidates []PacketEgressCandidate
	MaxPayload int
}

// SetPacketEgressPolicy replaces the outgoing policy for packet writes
// and for DATAGRAM ingress forwarded to s by helpers.SplicePackets. The policy is
// copied. Nil restores ordinary packet routing. An empty candidate list
// refuses data packets. Writes with PacketStreamOnly and reliable splice
// input continue to use the reliable stream. Guarded DATAGRAMs use only the
// selected path, including when the send options request additional copies.
// Replacing the policy can discard data still queued under the old policy.
// It is a Go-only local extension with no wire effect; packets under it
// still pass every datagram gate: the OPEN fence, the copy budget, their
// deadline and Datagram.SendBytes.
func (s *Stream) SetPacketEgressPolicy(policy *PacketEgressPolicy) error {
	if !s.ok() {
		return net.ErrClosed
	}
	defer runtime.KeepAlive(s)
	var p *core.PacketEgressPolicy
	if policy != nil {
		if policy.MaxPayload < 0 {
			return fmt.Errorf("%w: negative packet egress payload bound", ErrInvalidConfig)
		}
		p = &core.PacketEgressPolicy{MaxPayload: policy.MaxPayload, Candidates: make([]core.PacketEgressCandidate, len(policy.Candidates))}
		for i, c := range policy.Candidates {
			if c.PipeID >= UnassignedPipeID || c.Forms == 0 ||
				c.Forms & ^(PacketEgressNative|PacketEgressRecord|PacketEgressCapsule) != 0 || c.RecordMaxPayload < 0 {
				return fmt.Errorf("%w: invalid packet egress candidate %d", ErrInvalidConfig, i)
			}
			p.Candidates[i] = core.PacketEgressCandidate{
				Pipe: uint64(c.PipeID), Forms: uint8(c.Forms), RecordMaxPayload: c.RecordMaxPayload,
			}
		}
	}
	return streamref.Get(s).do(func(session *core.Session) error {
		return session.SetPacketEgressPolicy(streamref.Get(s).st, p)
	})
}
