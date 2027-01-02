package zmux

import (
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// A pipe's mark changes at most this often and only by more than 25 %.
const lowWaterRetune = 20 * core.Millisecond

// tcpInfo is the TCP socket under a carrier, when there is one: its
// low-water mark and its minimum RTT are optional carrier capabilities.
type tcpInfo struct {
	rc syscall.RawConn
	q  *tcpQuery
}

type tcpOperation uint8

const (
	queryUnsent tcpOperation = iota
	queryMinRTT
	setLowWater
)

// One bound Control callback serves all queries on the socket. The mutex
// protects the operation, its argument and its results through Control.
type tcpQuery struct {
	control func(uintptr)
	n       uint64
	d       time.Duration
	lowSet  uint64 // last successful option value
	low     int
	mu      sync.Mutex
	op      tcpOperation
	ok      bool
}

func newTCPQuery() *tcpQuery {
	q := &tcpQuery{}
	q.control = func(fd uintptr) {
		switch q.op {
		case queryUnsent:
			q.n, q.ok = tcpUnsent(fd)
		case queryMinRTT:
			q.d, q.ok = tcpMinRTT(fd)
		case setLowWater:
			q.setMark(fd)
		}
	}
	return q
}

func (t tcpInfo) run(op tcpOperation, low int) (uint64, time.Duration, bool) {
	if t.rc == nil {
		return 0, 0, false
	}
	q := t.q
	q.mu.Lock()
	defer q.mu.Unlock()
	q.op, q.low = op, low
	q.n, q.d, q.ok = 0, 0, false
	if t.rc.Control(q.control) != nil {
		return 0, 0, false
	}
	if op == setLowWater && q.ok {
		q.lowSet = q.n
	}
	return q.n, q.d, q.ok
}

// lowWaterChange reports whether a mark of want replaces one of set: a
// change by more than 25 %, so that rate noise does not reset the socket
// at every write.
func lowWaterChange(set, want uint64) bool { return want*4 > set*5 || want*4 < set*3 }

// socketShared reports a half whose socket also carries other traffic
// (CarrierSocketShared, for internal use by zmux modules).
func socketShared(x any) bool {
	s, ok := queueOwner(x).(interface{ CarrierSocketShared() bool })
	return ok && s.CarrierSocketShared()
}

func tcpOf(x any) tcpInfo {
	//goland:noinspection GoResourceLeak // borrowed view of the carrier; its owner closes it
	if c := carrierstats.TCPConnOf(x); c != nil {
		if rc, err := c.SyscallConn(); err == nil {
			return tcpInfo{rc: rc, q: newTCPQuery()}
		}
	}
	return tcpInfo{}
}

// Sample the mark under the session lock, before socket I/O.
func (c *Conn) joinLowWater() (mark int) {
	c.peek(func() { mark = c.s.InitialLowWater() })
	return mark
}

func (pd *pipeDrv) initLowWater(low int) bool {
	//goland:noinspection GoBoolExpressions // hasLowWater depends on the platform
	if !hasLowWater || low <= 0 || pd.sharedSocket || pd.tcp.rc == nil {
		return false
	}
	pd.tuneLowWater = true
	return pd.tcp.setLowWater(low)
}

// Apply hysteresis to the bounded target. A smaller buffer is a hard cap.
func (q *tcpQuery) applyMark(limit int, set func(int) error) {
	if limit <= 0 {
		return
	}
	mark := min(q.low, limit)
	if q.lowSet <= uint64(limit) && !lowWaterChange(q.lowSet, uint64(mark)) {
		q.n, q.ok = q.lowSet, true
		return
	}
	q.n, q.ok = uint64(mark), set(mark) == nil
}

// setLowWater sets TCP_NOTSENT_LOWAT where the platform has it; true when
// the carrier now bounds its unsent bytes.
func (t tcpInfo) setLowWater(n int) bool {
	_, _, ok := t.run(setLowWater, n)
	return ok
}

// minRTT is the carrier's own minimum RTT (Linux tcpi_min_rtt, Windows
// MinRttUs); Darwin reports only a smoothed value, which is not used.
func (t tcpInfo) minRTT() (time.Duration, bool) {
	_, d, ok := t.run(queryMinRTT, 0)
	return d, ok && d > 0
}

// unsent is the carrier's unsent count, an optional capability: the bytes
// the socket holds and has not sent (Linux SIOCOUTQNSD).
func (t tcpInfo) unsent() (uint64, bool) {
	n, _, ok := t.run(queryUnsent, 0)
	return n, ok
}

func (t tcpInfo) hasMinRTT() bool {
	_, ok := t.minRTT()
	return ok
}

// Query the actual read half, which may differ from the writer's socket.
// No second reader may take bytes away from the framing decoder.
func tcpQueued(c *net.TCPConn) int {
	raw, err := c.SyscallConn()
	if err != nil {
		return 0
	}
	var count int
	if raw.Control(func(fd uintptr) { count = tcpUnread(fd) }) != nil {
		return 0
	}
	return count
}
