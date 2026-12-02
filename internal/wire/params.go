package wire

import (
	"bytes"
	"slices"

	"github.com/zmuxio/zmux-go/varint"
)

// Transport parameter identifiers.
const (
	ParamMaxIdleTimeout         uint64 = 0x01
	ParamInitialMaxData         uint64 = 0x04
	ParamMaxStreamDataBidiLoc   uint64 = 0x05
	ParamMaxStreamDataBidiRem   uint64 = 0x06
	ParamMaxStreamDataUni       uint64 = 0x07
	ParamMaxStreamsBidi         uint64 = 0x08
	ParamMaxStreamsUni          uint64 = 0x09
	ParamResetStreamAt          uint64 = 0x1d
	ParamMaxDatagramFrameSize   uint64 = 0x20
	ParamMaxRecordSize          uint64 = 0x0571c59429cd0845
	ParamRole                   uint64 = 0x17240207
	ParamGoAway                 uint64 = 0x04528a5f
	ParamPreamble               uint64 = 0x0439e07a
	ParamPriority               uint64 = 0x31e7139d
	ParamRetiredDatagramFlows   uint64 = 0x0af391ed
	ParamDatagramFamily         uint64 = 0x27e7a042
	ParamMultipath              uint64 = 0x30dc2978
	ParamSessionCrypto          uint64 = 0x026f24b5
	ParamAckThreshold           uint64 = 0x2762c7e5
	ParamPipeAck                uint64 = 0x34b47621
	ParamMaxAckDelay            uint64 = 0x17fa1ed6
	ParamMaxLanes               uint64 = 0x27856ef0
	ParamResume                 uint64 = 0x0d5778ce
	ParamCarrierDatagrams       uint64 = 0x3d274c5f
	ParamCarrierDatagramPadding uint64 = 0x2071d4ee
	ParamPipeHold               uint64 = 0x023f6bbd
	ParamAckTime                uint64 = 0x3746be20
	ParamPeerQuality            uint64 = 0x0e078660
	ParamAppProtocols           uint64 = 0x3d4f9c2a8b1e6075 // the qmux crate's hook
)

// RecordFloor is the carrier record floor: every carrier takes records of
// this many bytes (SPEC.md Section 3.2).
const RecordFloor = 8192

// MaxPreambleSize is the largest zmux_preamble value (EXTENSIONS.md Section
// 4.1): the record floor less 32, so that the offset-0 STREAM frame carrying a
// full preamble fits any carrier.
const MaxPreambleSize = RecordFloor - 32

// DefaultMaxRecordSize is the limit when max_record_size is absent.
const DefaultMaxRecordSize = 16382

// MaxRecordSize is zmux's own max_record_size: the largest record it
// accepts, and the largest it sends to a peer that accepts more.
const MaxRecordSize = 65535

// Secret flags of zmux_multipath.
const (
	SecretExporter = 0x01
	SecretPSK      = 0x04
)

// Roles of zmux_role.
const (
	RoleInitiator = 0
	RoleResponder = 1
	RoleAuto      = 2
)

// Has bits for Params.Has.
const (
	HasIdle uint32 = 1 << iota
	HasMaxData
	HasBidiLocal
	HasBidiRemote
	HasUni
	HasStreamsBidi
	HasStreamsUni
	HasResetAt
	HasDatagram
	HasRecordSize
	HasRole
	HasGoAway
	HasPreamble
	HasPriority
	HasDatagramFamily
	HasMultipath
	HasAckThreshold
	HasPipeAck
	HasAckDelay
	HasLanes
	HasResume
	HasAppProtocols
	HasCarrierDatagrams
	HasSessionCrypto
	HasCarrierDatagramPadding
	// HasPipeHold is zmux_pipe_hold: sent only with zmux_multipath, and
	// ignored (cleared on decoding) without it.
	HasPipeHold
	HasAckTime
	HasPeerQuality
)

// HasAnyZmux are the zmux parameters whose presence identifies a zmux peer.
const HasAnyZmux = HasRole | HasGoAway | HasPreamble | HasPriority | HasDatagramFamily | HasMultipath |
	HasAckThreshold | HasPipeAck | HasAckDelay | HasLanes | HasResume | HasCarrierDatagrams | HasSessionCrypto | HasCarrierDatagramPadding |
	HasAckTime | HasPeerQuality

// Params is a set of transport parameters.
type Params struct {
	// SessionCrypto is zmux_session_crypto: the Join Suites and Groups.
	SessionCrypto        SessionCrypto
	Locator              []byte
	AppProtocols         [][]byte
	GreaseValue          []byte
	MaxIdleTimeout       uint64 // ms
	InitialMaxData       uint64
	MaxStreamDataBidiLoc uint64
	MaxStreamDataBidiRem uint64
	MaxStreamDataUni     uint64
	MaxStreamsBidi       uint64
	MaxStreamsUni        uint64
	MaxDatagramFrameSize uint64
	MaxRecordSize        uint64 // DefaultMaxRecordSize when absent
	Role                 uint64
	RoleNonce            uint64
	Preamble             uint64
	AckThreshold         uint64
	MaxAckDelay          uint64 // ms
	MaxLanes             uint64
	ResumeGrace          uint64 // ms
	// GREASE parameter to send (encoding only); GreaseID 0: none (a
	// GREASE ID is never 0).
	GreaseID     uint64
	Has          uint32
	SessionNonce [16]byte
	LaneKey      [16]byte
	SecretFlags  uint8
	// LegacyDatagrams (decoding only): an earlier zmux endpoint that
	// sent zmux evidence but no zmux_datagram_family, with or without
	// the retired zmux_datagram_flows. It is the same family, but its
	// datagrams cannot be interpreted, so neither end uses them; the
	// rest of the session is unaffected.
	LegacyDatagrams bool
}

// IsZmux reports whether the parameters identify a zmux endpoint.
func (p *Params) IsZmux() bool { return p.Has&HasAnyZmux != 0 }

func isProhibited(id uint64) bool {
	return id == 0x00 || id == 0x02 || id == 0x03 || (id >= 0x0a && id <= 0x10)
}

var paramBits = map[uint64]uint32{
	ParamMaxIdleTimeout: HasIdle, ParamInitialMaxData: HasMaxData, ParamMaxStreamDataBidiLoc: HasBidiLocal,
	ParamMaxStreamDataBidiRem: HasBidiRemote, ParamMaxStreamDataUni: HasUni, ParamMaxStreamsBidi: HasStreamsBidi,
	ParamMaxStreamsUni: HasStreamsUni, ParamResetStreamAt: HasResetAt, ParamMaxDatagramFrameSize: HasDatagram,
	ParamMaxRecordSize: HasRecordSize, ParamRole: HasRole, ParamGoAway: HasGoAway, ParamPreamble: HasPreamble,
	ParamPriority: HasPriority, ParamDatagramFamily: HasDatagramFamily, ParamMultipath: HasMultipath, ParamSessionCrypto: HasSessionCrypto,
	ParamAckThreshold: HasAckThreshold, ParamPipeAck: HasPipeAck, ParamMaxAckDelay: HasAckDelay,
	ParamMaxLanes: HasLanes, ParamResume: HasResume, ParamAppProtocols: HasAppProtocols,
	ParamCarrierDatagrams:       HasCarrierDatagrams,
	ParamCarrierDatagramPadding: HasCarrierDatagramPadding,
	ParamPipeHold:               HasPipeHold,
	ParamAckTime:                HasAckTime,
	ParamPeerQuality:            HasPeerQuality,
}

// DecodeParams decodes and validates a parameter block, those of
// the extensions included. Unknown parameters are ignored. It allocates only for the locator and application protocols.
func DecodeParams(b []byte, p *Params) *Error {
	*p = Params{MaxRecordSize: DefaultMaxRecordSize}
	// Duplicate detection: known parameters use the Has bits; unknown ones
	// are collected and checked once sorted (n log n: a block of thousands
	// of distinct unknown IDs costs no quadratic scan).
	r := reader{data: Parts{Head: b}}
	var seenUnknown []uint64
	retiredFlows := false
	for r.i < len(b) {
		id := r.varint()
		v := r.bytes(r.varint())
		if r.bad {
			return ErrParam("truncated parameter block")
		}
		if id == ParamRetiredDatagramFlows {
			if retiredFlows {
				return ErrParam("duplicate parameter")
			}
			if len(v) != 0 {
				return ErrParam("non-empty flag parameter")
			}
			retiredFlows = true
			continue
		}
		if isProhibited(id) {
			return ErrParam("prohibited QUIC parameter")
		}
		bit, known := paramBits[id]
		if !known {
			seenUnknown = append(seenUnknown, id)
			continue
		}
		if p.Has&bit != 0 {
			return ErrParam("duplicate parameter")
		}
		p.Has |= bit
		if err := p.decodeOne(id, v); err != nil {
			return err
		}
	}
	if len(p.AppProtocols) == 0 {
		p.Has &^= HasAppProtocols
	}
	slices.Sort(seenUnknown)
	for i := 1; i < len(seenUnknown); i++ {
		if seenUnknown[i] == seenUnknown[i-1] {
			return ErrParam("duplicate parameter")
		}
	}
	if retiredFlows || (p.IsZmux() && p.Has&HasDatagramFamily == 0) {
		// An earlier endpoint of the same family; its datagram encoding
		// differs, so no datagram is sent to this peer.
		p.LegacyDatagrams = true
		p.Has |= HasDatagramFamily
		p.Has &^= HasDatagram
		p.MaxDatagramFrameSize = 0
	}
	if p.Has&HasMultipath == 0 {
		p.Has &^= HasPipeHold // meaningful only with zmux_multipath
	}
	return p.validate()
}

func varintValue(v []byte) (uint64, *Error) {
	x, n := varint.ConsumeVarint(v)
	if n == 0 || n != len(v) {
		return 0, ErrParam("malformed varint parameter")
	}
	return x, nil
}

func (p *Params) decodeOne(id uint64, v []byte) *Error {
	var err *Error
	switch id {
	case ParamResetStreamAt, ParamGoAway, ParamPriority, ParamDatagramFamily, ParamPipeAck, ParamCarrierDatagrams, ParamCarrierDatagramPadding, ParamPipeHold,
		ParamAckTime, ParamPeerQuality:
		if len(v) != 0 {
			return ErrParam("non-empty flag parameter")
		}
	case ParamMaxIdleTimeout:
		p.MaxIdleTimeout, err = varintValue(v)
	case ParamInitialMaxData:
		p.InitialMaxData, err = varintValue(v)
	case ParamMaxStreamDataBidiLoc:
		p.MaxStreamDataBidiLoc, err = varintValue(v)
	case ParamMaxStreamDataBidiRem:
		p.MaxStreamDataBidiRem, err = varintValue(v)
	case ParamMaxStreamDataUni:
		p.MaxStreamDataUni, err = varintValue(v)
	case ParamMaxStreamsBidi:
		p.MaxStreamsBidi, err = varintValue(v)
		if err == nil && p.MaxStreamsBidi > max60 {
			err = ErrParam("initial_max_streams_bidi above 2^60")
		}
	case ParamMaxStreamsUni:
		p.MaxStreamsUni, err = varintValue(v)
		if err == nil && p.MaxStreamsUni > max60 {
			err = ErrParam("initial_max_streams_uni above 2^60")
		}
	case ParamMaxDatagramFrameSize:
		p.MaxDatagramFrameSize, err = varintValue(v)
	case ParamMaxRecordSize:
		p.MaxRecordSize, err = varintValue(v)
		if err == nil && p.MaxRecordSize < DefaultMaxRecordSize {
			err = ErrParam("max_record_size below 16382")
		}
	case ParamRole:
		x, n := varint.ConsumeVarint(v)
		if n == 0 || x > 2 {
			return ErrParam("zmux_role")
		}
		p.Role = x
		rest := v[n:]
		if x == RoleAuto {
			if len(rest) != 8 {
				return ErrParam("zmux_role nonce")
			}
			for _, c := range rest {
				p.RoleNonce = p.RoleNonce<<8 | uint64(c)
			}
		} else if len(rest) != 0 {
			return ErrParam("zmux_role extra bytes")
		}
	case ParamPreamble:
		p.Preamble, err = varintValue(v)
	case ParamMultipath:
		if len(v) < 18 {
			return ErrParam("zmux_multipath too short")
		}
		p.SecretFlags = v[0]
		copy(p.SessionNonce[:], v[1:17])
		ll := int(v[17])
		if len(v) != 18+ll {
			return ErrParam("zmux_multipath locator")
		}
		p.Locator = bytes.Clone(v[18:])
	case ParamSessionCrypto:
		var ok bool
		if p.SessionCrypto, ok = DecodeSessionCrypto(v); !ok {
			err = ErrParam("zmux_session_crypto")
		}
	case ParamAckThreshold:
		p.AckThreshold, err = varintValue(v)
		if err == nil && p.AckThreshold < 1024 {
			err = ErrParam("zmux_ack_threshold below 1024")
		}
	case ParamMaxAckDelay:
		p.MaxAckDelay, err = varintValue(v)
		if err == nil && p.MaxAckDelay >= 1<<14 {
			err = ErrParam("zmux_max_ack_delay out of range")
		}
	case ParamMaxLanes:
		x, n := varint.ConsumeVarint(v)
		if n == 0 || x == 0 || len(v)-n != 16 {
			return ErrParam("zmux_max_lanes")
		}
		p.MaxLanes = x
		copy(p.LaneKey[:], v[n:])
	case ParamResume:
		p.ResumeGrace, err = varintValue(v)
		if err == nil && p.ResumeGrace == 0 {
			err = ErrParam("zmux_resume grace 0")
		}
	case ParamAppProtocols:
		// zmux does not define this parameter (SPEC 13.2, 13.3): a value
		// that is not a non-empty list of varint-length-prefixed names is
		// ignored like an unknown parameter.
		var names [][]byte
		for len(v) > 0 {
			l, n := varint.ConsumeVarint(v)
			if n == 0 || l > uint64(len(v)-n) {
				names = nil
				break
			}
			names = append(names, bytes.Clone(v[n:n+int(l)]))
			v = v[n+int(l):]
		}
		p.AppProtocols = names
	}
	return err
}

func (p *Params) validate() *Error {
	ackish := p.Has&(HasMultipath|HasPipeAck) != 0
	if p.Has&(HasAckThreshold|HasAckDelay|HasLanes) != 0 && !ackish {
		return ErrParam("companion parameter without zmux_multipath or zmux_pipe_ack")
	}
	if (p.Has&HasSessionCrypto != 0) != (p.Has&HasMultipath != 0) {
		return ErrParam("zmux_session_crypto and zmux_multipath go together")
	}
	if p.Has&HasResume != 0 && p.Has&HasMultipath == 0 {
		return ErrParam("zmux_resume without zmux_multipath")
	}
	if p.Has&HasCarrierDatagramPadding != 0 && (p.Has&HasCarrierDatagrams == 0 || p.MaxDatagramFrameSize == 0) {
		return ErrParam("zmux_carrier_datagram_padding requires carrier datagrams and a positive max_datagram_frame_size")
	}
	if p.Has&HasPreamble != 0 {
		if p.Has&HasResetAt == 0 {
			return ErrParam("zmux_preamble without reset_stream_at")
		}
		if p.Preamble < 1 || p.Preamble > MaxPreambleSize || p.Preamble > p.MaxRecordSize-32 ||
			p.Preamble > p.MaxStreamDataBidiRem || p.Preamble > p.MaxStreamDataUni {
			return ErrParam("zmux_preamble out of range")
		}
	}
	return nil
}

func appendParam(b []byte, id uint64, v []byte) []byte {
	b = varint.AppendVarint(b, id)
	b = varint.AppendVarint(b, uint64(len(v)))
	return append(b, v...)
}

func appendVarintParam(b []byte, id, v uint64) []byte {
	b = varint.AppendVarint(b, id)
	b = varint.AppendVarint(b, uint64(varint.SizeVarint(v)))
	return varint.AppendVarint(b, v)
}

// AppendParams encodes the parameters present in p.Has. A Locator beyond the 255
// bytes its length field holds is an error.
func AppendParams(b []byte, p *Params) ([]byte, *Error) {
	h := p.Has
	if h&HasMultipath != 0 && len(p.Locator) > 255 {
		return nil, ErrParam("zmux_multipath locator over 255 bytes")
	}
	if h&HasIdle != 0 {
		b = appendVarintParam(b, ParamMaxIdleTimeout, p.MaxIdleTimeout)
	}
	if h&HasMaxData != 0 {
		b = appendVarintParam(b, ParamInitialMaxData, p.InitialMaxData)
	}
	if h&HasBidiLocal != 0 {
		b = appendVarintParam(b, ParamMaxStreamDataBidiLoc, p.MaxStreamDataBidiLoc)
	}
	if h&HasBidiRemote != 0 {
		b = appendVarintParam(b, ParamMaxStreamDataBidiRem, p.MaxStreamDataBidiRem)
	}
	if h&HasUni != 0 {
		b = appendVarintParam(b, ParamMaxStreamDataUni, p.MaxStreamDataUni)
	}
	if h&HasStreamsBidi != 0 {
		b = appendVarintParam(b, ParamMaxStreamsBidi, p.MaxStreamsBidi)
	}
	if h&HasStreamsUni != 0 {
		b = appendVarintParam(b, ParamMaxStreamsUni, p.MaxStreamsUni)
	}
	if h&HasResetAt != 0 {
		b = appendParam(b, ParamResetStreamAt, nil)
	}
	if h&HasDatagram != 0 {
		b = appendVarintParam(b, ParamMaxDatagramFrameSize, p.MaxDatagramFrameSize)
	}
	if h&HasRecordSize != 0 {
		b = appendVarintParam(b, ParamMaxRecordSize, p.MaxRecordSize)
	}
	if h&HasRole != 0 {
		v := varint.AppendVarint(nil, p.Role)
		if p.Role == RoleAuto {
			for i := 7; i >= 0; i-- {
				v = append(v, byte(p.RoleNonce>>(8*i)))
			}
		}
		b = appendParam(b, ParamRole, v)
	}
	if h&HasGoAway != 0 {
		b = appendParam(b, ParamGoAway, nil)
	}
	if h&HasPreamble != 0 {
		b = appendVarintParam(b, ParamPreamble, p.Preamble)
	}
	if h&HasPriority != 0 {
		b = appendParam(b, ParamPriority, nil)
	}
	if h&HasDatagramFamily != 0 {
		b = appendParam(b, ParamDatagramFamily, nil)
	}
	if h&HasCarrierDatagrams != 0 {
		b = appendParam(b, ParamCarrierDatagrams, nil)
	}
	if h&HasCarrierDatagramPadding != 0 {
		b = appendParam(b, ParamCarrierDatagramPadding, nil)
	}
	if h&HasMultipath != 0 {
		v := make([]byte, 0, 18+len(p.Locator))
		v = append(v, p.SecretFlags)
		v = append(v, p.SessionNonce[:]...)
		v = append(v, byte(len(p.Locator)))
		v = append(v, p.Locator...)
		b = appendParam(b, ParamMultipath, v)
		b = appendParam(b, ParamSessionCrypto, p.SessionCrypto.Append(nil))
		if h&HasPipeHold != 0 {
			b = appendParam(b, ParamPipeHold, nil)
		}
	}
	if h&HasAckThreshold != 0 {
		b = appendVarintParam(b, ParamAckThreshold, p.AckThreshold)
	}
	if h&HasPipeAck != 0 {
		b = appendParam(b, ParamPipeAck, nil)
	}
	if h&HasAckTime != 0 {
		b = appendParam(b, ParamAckTime, nil)
	}
	if h&HasPeerQuality != 0 {
		b = appendParam(b, ParamPeerQuality, nil)
	}
	if h&HasAckDelay != 0 {
		b = appendVarintParam(b, ParamMaxAckDelay, p.MaxAckDelay)
	}
	if h&HasLanes != 0 {
		v := varint.AppendVarint(nil, p.MaxLanes)
		v = append(v, p.LaneKey[:]...)
		b = appendParam(b, ParamMaxLanes, v)
	}
	if h&HasResume != 0 {
		b = appendVarintParam(b, ParamResume, p.ResumeGrace)
	}
	if h&HasAppProtocols != 0 {
		var v []byte
		for _, a := range p.AppProtocols {
			v = varint.AppendVarint(v, uint64(len(a)))
			v = append(v, a...)
		}
		b = appendParam(b, ParamAppProtocols, v)
	}
	if p.GreaseID != 0 {
		b = appendParam(b, p.GreaseID, p.GreaseValue)
	}
	return b, nil
}
