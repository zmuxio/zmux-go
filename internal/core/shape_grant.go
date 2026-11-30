package core

import (
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
)

// shapeGrant is one overhead grant: what a grant action took from the grant
// account (Budget.Grant) at, granted allowance for ongoing increments until
// the profile window has passed (shaping-engine.md, Overhead grants).
type shapeGrant struct {
	pipe         *Pipe // whose machine asked
	at           Time
	seq          uint64
	amount, used uint64
	expired      bool
}

// grantPart is the part of a reservation one grant admitted.
type grantPart struct {
	seq uint64
	n   uint64
}

// grantSpan is the window after which a grant expires.
func (s *Session) grantSpan() Duration { return Duration(s.shapeWindow()) * Second }

// expireGrants retires the grants older than the window; their unused bytes
// count as expired, and fully expired, unreferenced grants are dropped.
func (s *Session) expireGrants() {
	sh := s.shp
	if sh == nil {
		return
	}
	span := s.grantSpan()
	for i := range sh.grants {
		g := &sh.grants[i]
		if !g.expired && s.now >= g.at.Add(span) {
			g.expired = true
			s.grantExpired(g, g.amount-g.used)
		}
	}
	// A grant stays while a reservation may still give bytes back to it.
	for len(sh.grants) > 0 && sh.grants[0].expired && sh.grants[0].used == 0 {
		sh.grants = sh.grants[1:]
	}
}

func (s *Session) grantExpired(g *shapeGrant, n uint64) {
	if n == 0 {
		return
	}
	st := &s.shp.stats
	st.Grants.Expired = satAdd(st.Grants.Expired, n)
	if g.pipe != nil {
		g.pipe.grants.Expired = satAdd(g.pipe.grants.Expired, n)
	}
}

// grantRoom is the unexpired, unused granted allowance.
func (s *Session) grantRoom() uint64 {
	if s.shp == nil || len(s.shp.grants) == 0 {
		return 0
	}
	s.expireGrants()
	var room uint64
	for i := range s.shp.grants {
		if g := &s.shp.grants[i]; !g.expired {
			room = satAdd(room, g.amount-g.used)
		}
	}
	return room
}

// takeGrants takes what each grant action of an entry of p's machine asked
// for from the grant account.
func (ps *pipeShape) takeGrants(r *shaping.Effects) {
	s := ps.s
	sh := s.shp
	if r.Set&shaping.EffectGrant == 0 || sh == nil {
		return
	}
	sh.grantAcct.accrue(usOf(s.now), 0)
	for _, n := range r.Grants {
		take := min(n, sh.grantAcct.left())
		if take == 0 {
			continue
		}
		sh.grantAcct.level -= take
		sh.grantAcct.spend(take)
		sh.grantSeq++
		sh.grants = append(sh.grants, shapeGrant{pipe: ps.p, at: s.now, seq: sh.grantSeq, amount: take})
		sh.stats.Grants.Granted = satAdd(sh.stats.Grants.Granted, take)
		ps.p.grants.Granted = satAdd(ps.p.grants.Granted, take)
	}
}

// grantFor admits up to extra bytes of a reservation from the grants, oldest
// first, and reports the admitted amount and the grants it came from.
func (s *Session) grantFor(extra uint64, parts []grantPart) (uint64, []grantPart) {
	if extra == 0 || s.grantRoom() == 0 {
		return 0, parts
	}
	var got uint64
	for i := range s.shp.grants {
		g := &s.shp.grants[i]
		if got == extra {
			break
		}
		if g.expired || g.used == g.amount {
			continue
		}
		n := min(extra-got, g.amount-g.used)
		g.used += n
		got += n
		parts = append(parts, grantPart{seq: g.seq, n: n})
	}
	return got, parts
}

// useGrants takes up to n proved bytes from reservation d's granted part,
// oldest grant first, as used, and returns how many it took.
func (s *Session) useGrants(d *shapeDispatch, n uint64) uint64 {
	n = min(n, d.granted)
	if n == 0 || s.shp == nil {
		return 0
	}
	left := n
	for i := range d.grantParts {
		part := &d.grantParts[i]
		m := min(left, part.n)
		if m == 0 {
			continue
		}
		part.n -= m
		left -= m
		if g := s.grantBySeq(part.seq); g != nil {
			g.used -= m
			g.amount -= m // consumed: no longer the grant's
		}
	}
	d.granted -= n
	st := &s.shp.stats
	st.Grants.Used = satAdd(st.Grants.Used, n)
	if d.pipe != nil {
		d.pipe.grants.Used = satAdd(d.pipe.grants.Used, n)
	}
	return n
}

// releaseGrants gives the unproved granted part of an ended reservation back
// to its grants, newest first; to an expired grant it counts as expired.
func (s *Session) releaseGrants(d *shapeDispatch) {
	if s.shp == nil || len(d.grantParts) == 0 {
		return
	}
	for _, part := range slices.Backward(d.grantParts) {
		if part.n == 0 {
			continue
		}
		if g := s.grantBySeq(part.seq); g != nil {
			g.used -= part.n
			if g.expired {
				s.grantExpired(g, part.n)
			}
		}
	}
	d.granted, d.grantParts = 0, nil
	s.expireGrants()
}

func (s *Session) grantBySeq(seq uint64) *shapeGrant {
	for i := range s.shp.grants {
		if s.shp.grants[i].seq == seq {
			return &s.shp.grants[i]
		}
	}
	return nil
}
