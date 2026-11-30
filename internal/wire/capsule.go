package wire

import (
	"errors"

	"github.com/zmuxio/zmux-go/varint"
)

// CapsuleDatagram is the RFC 9297 DATAGRAM capsule type.
const CapsuleDatagram = 0x00

var (
	// ErrCapsuleOversized is a capsule above its receive bound.
	ErrCapsuleOversized = errors.New("capsule above the bound")
	// ErrCapsuleTruncated is a DATAGRAM Value too short for its Context ID,
	// or (for callers) the stream ending inside a capsule.
	ErrCapsuleTruncated = errors.New("stream ended inside a capsule")
)

// CapsuleHeaderLen is the length of the header (Type, Length and, for
// DATAGRAM, the Context ID) of a capsule of type typ with n payload bytes.
func CapsuleHeaderLen(typ, cx uint64, n int) int {
	ctx := 0
	if typ == CapsuleDatagram {
		ctx = varint.SizeVarint(cx)
	}
	return varint.SizeVarint(typ) + varint.SizeVarint(uint64(n+ctx)) + ctx
}

// MaxCapsuleLen is the largest encoding of a DATAGRAM capsule with at
// most maxPayload payload bytes and any Context ID.
func MaxCapsuleLen(maxPayload int) int {
	return CapsuleHeaderLen(CapsuleDatagram, varint.MaxVarint, maxPayload) + maxPayload
}

// AppendCapsuleHeader appends the header of a capsule of type typ with n
// payload bytes; cx is the Context ID of a DATAGRAM capsule and unused
// otherwise.
func AppendCapsuleHeader(b []byte, typ, cx uint64, n int) []byte {
	b = varint.AppendVarint(b, typ)
	if typ != CapsuleDatagram {
		return varint.AppendVarint(b, uint64(n))
	}
	b = varint.AppendVarint(b, uint64(varint.SizeVarint(cx)+n))
	return varint.AppendVarint(b, cx)
}

// CapsuleHeader is a parsed capsule header; for DATAGRAM it includes the
// Context ID, and Payload is the rest of the Value.
type CapsuleHeader struct {
	Type, Context, Payload uint64
	Len                    int // header bytes
}

// varintNeed returns how many more bytes the varint starting b needs.
func varintNeed(b []byte) int {
	if len(b) == 0 {
		return 1
	}
	return 1<<(b[0]>>6) - len(b)
}

// ParseCapsuleHeader parses a capsule header at the start of b with a
// receive bound of limit DATAGRAM payload bytes; need is the bytes still
// missing (0: complete). A Length above maxUnknown for an unknown type, a
// DATAGRAM payload above limit (ErrCapsuleOversized), and a DATAGRAM
// Value too short for its Context ID (ErrCapsuleTruncated) are errors.
func ParseCapsuleHeader(b []byte, limit int, maxUnknown uint64) (h CapsuleHeader, need int, err error) {
	typ, i := varint.ConsumeVarint(b)
	if i == 0 {
		return h, varintNeed(b), nil
	}
	ln, k := varint.ConsumeVarint(b[i:])
	if k == 0 {
		return h, varintNeed(b[i:]), nil
	}
	i += k
	h.Type = typ
	if typ != CapsuleDatagram {
		if ln > maxUnknown {
			return h, 0, ErrCapsuleOversized
		}
		h.Payload, h.Len = ln, i
		return h, 0, nil
	}
	if ln > uint64(limit)+8 {
		return h, 0, ErrCapsuleOversized
	}
	if ln == 0 {
		return h, 0, ErrCapsuleTruncated
	}
	if len(b) == i {
		return h, 1, nil
	}
	l := 1 << (b[i] >> 6)
	if uint64(l) > ln {
		return h, 0, ErrCapsuleTruncated
	}
	if len(b) < i+l {
		return h, i + l - len(b), nil
	}
	h.Context, _ = varint.ConsumeVarint(b[i:])
	h.Payload, h.Len = ln-uint64(l), i+l
	if h.Payload > uint64(limit) {
		return h, 0, ErrCapsuleOversized
	}
	return h, 0, nil
}
