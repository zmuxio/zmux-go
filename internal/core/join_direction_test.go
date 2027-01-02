package core

import (
	"fmt"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// oneWayPair has one pipe that sends and one that receives, and no slot left.
func oneWayPair(t *testing.T) (m *cwSim, send, receive uint64) {
	t.Helper()
	m = quietPair(t, 3, true, 0)
	send, receive = m.joinDirection(0), m.joinDirection(1)
	m.run(200*Millisecond, never)
	a := m.end[0]
	if err := a.DrainAttachments([]uint64{0}); err != nil {
		t.Fatal(err)
	}
	if !m.run(20*Second, func() bool { return len(a.pipes) == 2 && len(m.end[1].pipes) == 2 }) {
		t.Fatal("drain did not finish")
	}
	for _, s := range m.end {
		setLimit(t, s, 2, 0)
	}
	return m, send, receive
}

// waiting starts a join in dir, held as a standby if asked, that finds no slot.
func (m *cwSim) waiting(dir uint8, standby bool) (uint64, *Signal) {
	m.t.Helper()
	w := NewSignal()
	id, _, err := m.end[0].AddPipe(JoinOptions{In: m.info, Out: m.info, Dir: dir, Mode: join.Sealed, Hold: standby})
	if err != nil {
		m.t.Fatal(err)
	}
	if m.prepared(id, w) {
		m.t.Fatal("a join found a slot at the limit")
	}
	return id, w
}

func (m *cwSim) prepared(id uint64, w *Signal) bool {
	m.t.Helper()
	w.Drain()
	_, ready, err := m.end[0].JoinPrepare(id, w)
	if err != nil {
		m.t.Fatal(err)
	}
	return ready
}

// The slot of a lost pipe goes to the join that restores its direction,
// whichever join waited first and whether or not the pipe has retired.
func TestSlotRestoresDirection(t *testing.T) {
	for _, dir := range []uint8{0, 1} {
		for _, retired := range []bool{false, true} {
			t.Run(fmt.Sprintf("dir=%d/retired=%t", dir, retired), func(t *testing.T) {
				m, send, receive := oneWayPair(t)
				a := m.end[0]
				lost := send
				if dir == 1 {
					lost = receive
				}
				other, otherW := m.waiting(1-dir, false)
				standby, standbyW := m.waiting(2, true)
				needed, neededW := m.waiting(dir, false)
				p := a.pipe(lost)
				a.failPipe(p, wire.PipeFailed, errCWDead)
				if retired {
					a.retire(p, false)
				}
				if !otherW.queued || !neededW.queued {
					t.Fatal("waiting joins not woken")
				}
				if m.prepared(other, otherW) || m.prepared(standby, standbyW) {
					t.Fatal("the slot went to a join that restores nothing")
				}
				if !m.prepared(needed, neededW) {
					t.Fatal("the join that restores the direction still waits")
				}
				// Once that join is gone, the slot is anyone's.
				a.FailJoin(needed, errCWDead)
				if !otherW.queued || !m.prepared(other, otherW) {
					t.Fatal("the slot stayed reserved")
				}
			})
		}
	}
}
