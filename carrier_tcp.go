package zmux

import (
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// Low-water marks of TCP carriers: floors of 128 KiB on a single pipe and
// 32 KiB per pipe of a multipath session, raised to R_p x RTT_min_p / 8
// (core NotsentLowat) and never above the socket's send buffer.
const (
	singleLowWater = 128 << 10
	multiLowWater  = 32 << 10
	// lowWaterRetune: a pipe's mark changes at most this often, and only
	// by more than 25 %.
	lowWaterRetune = 20 * core.Millisecond
)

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
			q.ok = setNotsentLowat(fd, q.low) == nil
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
	return q.n, q.d, q.ok
}

// lowWaterChange reports whether a mark of want replaces one of set: a
// change by more than 25 %, so that rate noise does not reset the socket
// at every write.
func lowWaterChange(set, want uint64) bool { return want*4 > set*5 || want*4 < set*3 }

// socketShared reports a half whose socket also carries other traffic
// (CarrierSocketShared, for internal use by zmux modules).
func socketShared(x any) bool {
	s, ok := unprefixed(x).(interface{ CarrierSocketShared() bool })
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
