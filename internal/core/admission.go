package core

import (
	"math"
	"math/bits"
)

// Admission is the cross-binding logical vector. Physical grant sizes
// follow the Go storage plan independently.
type Admission struct{ Window, Bidi, Uni, MaxRecord uint64 }

func (v Admission) Logical() uint64 {
	return v.Window + 512*v.Bidi + 256*v.Uni + 4*v.MaxRecord
}

func slotBatch(window uint64, kind int) uint64 {
	return max(1, window/4/(512>>kind))
}

func (c *Config) requestedAdmission() Admission {
	l := &c.Local
	return Admission{l.InitialMaxData, min(l.MaxStreamsBidi, slotBatch(l.MaxStreamDataBidiRem, 0)), min(l.MaxStreamsUni, slotBatch(l.MaxStreamDataUni, 1)), l.MaxRecordSize}
}

// Scale both kinds by one fraction, rounding each up. Even the largest
// wire windows can be multiplied here without truncating the numerator.
func (v Admission) fit(room, cost uint64) (Admission, bool) {
	minimum := min(v.Window, uint64(MinConnWindow))
	if minimum > room/receiveCreditCost {
		return Admission{}, false
	}
	count := (room - minimum*receiveCreditCost) / cost
	n := max(v.Bidi, v.Uni)
	if v.Bidi+v.Uni > count {
		scale := func(k, x uint64) uint64 {
			hi, lo := bits.Mul64(k, x)
			q, r := bits.Div64(hi, lo, n)
			if r != 0 {
				q++
			}
			return q
		}
		lo, hi := uint64(0), n
		for lo < hi {
			k := (lo + hi + 1) / 2
			if scale(k, v.Bidi)+scale(k, v.Uni) <= count {
				lo = k
			} else {
				hi = k - 1
			}
		}
		if lo == 0 {
			return Admission{}, false
		}
		v.Bidi, v.Uni = scale(lo, v.Bidi), scale(lo, v.Uni)
	}
	v.Window = min(v.Window, (room-(v.Bidi+v.Uni)*cost)/receiveCreditCost)
	return v, true
}

// Keep the exact high word for unlimited grants. Only the published
// projection is saturated. Finite comparisons use both words.
func (b *Budget) account(hi, lo uint64, refund bool) {
	if refund {
		var carry uint64
		b.low, carry = bits.Sub64(b.low, lo, 0)
		b.high, _ = bits.Sub64(b.high, hi, carry)
	} else {
		var carry uint64
		b.low, carry = bits.Add64(b.low, lo, 0)
		b.high, _ = bits.Add64(b.high, hi, carry)
	}
	b.generation++
	n := b.low
	if b.high != 0 || n > math.MaxInt64 {
		n = math.MaxInt64
	}
	b.peak = max(b.peak, n)
	b.used.Store(n)
	b.updatePressure()
	if refund {
		b.signalRelease()
	}
}

func debt(avail int64) int64 { return max(-avail, 0) }

func (s *Session) releaseSlots(n uint64) {
	if n == 0 {
		return
	}
	b := s.cfg.Budget
	b.mu.Lock()
	b.reserves.refundSlots(n, s.cfg.slotCost())
	hi, lo := bits.Mul64(n, s.cfg.slotCost())
	b.account(hi, lo, true)
	b.unlock()
}
