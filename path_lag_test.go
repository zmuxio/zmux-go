package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/zmuxio/zmux-go/internal/israce"
)

// lagPath is a path whose round trip changes. What is under way keeps its
// order, as on a TCP connection.
type lagPath struct {
	start time.Time
	rtt   func(at time.Duration) time.Duration
	mu    sync.Mutex
	loss  *rand.Rand // nil: nothing is lost
}

// again is how long the peer waits for a part that was lost: one round trip
// until it is sent again.
func (p *lagPath) again() time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.loss == nil || p.loss.IntN(100) != 0 {
		return 0
	}
	return p.now()
}

func (p *lagPath) now() time.Duration { return p.rtt(time.Since(p.start)) }

// lagConn delivers what is written to it over a lagPath, the end included.
type lagConn struct {
	net.Conn
	path *lagPath
	mu   sync.Mutex
	last time.Time
	q    chan lagPart
	end  sync.Once
}

type lagPart struct {
	at time.Time
	b  []byte // nil: the end
}

func (p *lagPath) conn(c net.Conn) *lagConn {
	l := &lagConn{Conn: c, path: p, q: make(chan lagPart, 1<<16)}
	go func() {
		for part := range l.q {
			time.Sleep(time.Until(part.at))
			_ = c.SetWriteDeadline(time.Now().Add(time.Second))
			if part.b != nil {
				if _, err := c.Write(part.b); err == nil {
					continue
				} // the peer no longer reads
			}
			_ = c.Close()
			return
		}
	}()
	return l
}

func (c *lagConn) put(b []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if at := time.Now().Add(c.path.now()/2 + c.path.again()); at.After(c.last) {
		c.last = at
	}
	c.q <- lagPart{c.last, b}
}

func (c *lagConn) Write(b []byte) (int, error) {
	c.put(append([]byte{}, b...))
	return len(b), nil
}

func (c *lagConn) Close() error {
	c.end.Do(func() {
		c.put(nil)
		_ = c.SetReadDeadline(time.Unix(1, 0))
	})
	return nil
}

type lagListener struct {
	*netx.ChanListener
	path *lagPath
}

func (l lagListener) Accept() (net.Conn, error) {
	c, err := l.ChanListener.Accept()
	if err != nil {
		return nil, err
	}
	return l.path.conn(c), nil
}

// lagResult is what a session went through while its path changed.
type lagResult struct {
	dials, joined int32
	suspensions   uint64
	stall         time.Duration // the longest between two arrivals of steady data
	answer        time.Duration // the longest a request took
	ended         []time.Duration
	most          int // pipes at once
	memory        int64
	again         uint64
}

// lagEnv is a session with resume over the given number of pipes of path, with
// a controller that dials over it as well.
func lagEnv(t *testing.T, path *lagPath, pipes int) (e *mpEnv, dials *atomic.Int32) {
	t.Helper()
	cc, sc := bubbleMPConfig(), bubbleMPConfig()
	cc.Multipath.ResumeTimeout, sc.Multipath.ResumeTimeout = 30*time.Second, 30*time.Second
	cc.Multipath.SteadyAttachments, sc.Multipath.SteadyAttachments = pipes, pipes
	ln := lagListener{netx.NewChanListener(nil, 0), path}
	dial := func(ctx context.Context) (net.Conn, error) {
		time.Sleep(path.now()) // the connection's own handshake
		nc, err := ln.Dial(ctx, nil)
		if err != nil {
			return nil, err
		}
		return path.conn(nc), nil
	}
	e = startMPEnv(t, cc, listenerFor(sc), ln, dial)
	for range pipes - 1 {
		e.addPipe(t, PipeOptions{})
	}
	dials = new(atomic.Int32)
	candidate := recoveryTestCandidate("repair", "repair", Both)
	candidate.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
		dials.Add(1)
		nc, err := dial(ctx)
		if err != nil {
			return nil, err
		}
		p := NetPipe(nc)
		p.Carrier = CarrierByteStream
		return []PipeIO{p}, nil
	}
	ctl := newRecoveryTestController(t, ControllerOptions{Domain: "repair", ClockDomain: cc.Runtime.ClockDomain, Candidates: []Candidate{candidate}})
	if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
		t.Fatal(err)
	}
	return e, dials
}

// runLag runs a session with a controller over the given number of pipes of a
// path with the given round trip, which starts to change after 10 s. With steady data both
// ends write all the time, else the client sends a request now and then.
func runLag(t *testing.T, pipes int, steady bool, length time.Duration, loss *rand.Rand, rtt func(time.Duration) time.Duration) (r lagResult) {
	t.Helper()
	const lead = 10 * time.Second
	t.Cleanup(func() { time.Sleep(time.Minute) }) // for what is still under way
	path := &lagPath{start: time.Now(), rtt: func(at time.Duration) time.Duration {
		if at < lead {
			return 10 * time.Millisecond
		}
		return rtt(at - lead)
	}, loss: loss}
	e, dials := lagEnv(t, path, pipes)
	time.Sleep(time.Until(path.start.Add(lead)))

	var mu sync.Mutex
	var work sync.WaitGroup
	var joined atomic.Int32
	stop := time.Now().Add(length)
	fail := func(what string, err error) { t.Errorf("%s after %v: %v", what, time.Since(path.start)-lead, err) }
	if steady {
		for _, ends := range [][2]*Conn{{e.client, e.server}, {e.server, e.client}} {
			work.Go(func() {
				st, err := ends[0].OpenUni(t.Context())
				if err != nil {
					fail("open", err)
					return
				}
				for n := 0; time.Now().Before(stop); n++ {
					b := make([]byte, 4<<10)
					for i := range b {
						b[i] = byte(n + i*7)
					}
					if _, err := st.Write(b); err != nil {
						fail("write", err)
						return
					}
					time.Sleep(40 * time.Millisecond)
				}
				if err := st.Close(); err != nil {
					fail("finish", err)
				}
			})
			work.Go(func() {
				st, err := ends[1].AcceptUni(t.Context())
				if err != nil {
					fail("accept", err)
					return
				}
				b, last := make([]byte, 4<<10), time.Now()
				for n := 0; ; n++ {
					_, err := io.ReadFull(st, b)
					if errors.Is(err, io.EOF) && !time.Now().Before(stop) {
						return
					}
					if err != nil {
						fail("read", err)
						return
					}
					for i := range b {
						if b[i] != byte(n+i*7) {
							fail("read", fmt.Errorf("wrong byte %d of part %d", i, n))
							return
						}
					}
					mu.Lock()
					r.stall = max(r.stall, time.Since(last))
					mu.Unlock()
					last = time.Now()
				}
			})
		}
	} else {
		work.Go(func() {
			for time.Now().Before(stop) {
				asked := time.Now()
				work.Go(func() {
					echoOnce(t, t.Context(), e.client, e.server)
					mu.Lock()
					r.answer = max(r.answer, time.Since(asked))
					mu.Unlock()
				})
				time.Sleep(3 * time.Second)
			}
		})
	}
	known := map[PipeID]bool{}
	for time.Now().Before(stop) {
		live := map[PipeID]bool{}
		for _, p := range e.client.Pipes() {
			if p.Stats().EndedAt.IsZero() {
				live[p.ID()] = true
			}
		}
		for id := range known {
			if !live[id] {
				r.ended = append(r.ended, (time.Since(path.start) - lead).Round(10*time.Millisecond))
			}
		}
		joined.Add(int32(len(live)))
		r.most = max(r.most, len(live))
		for _, c := range []*Conn{e.client, e.server} {
			r.memory = max(r.memory, int64(c.Diagnostics().Memory.Committed))
		}
		for id := range live {
			if known[id] {
				joined.Add(-1)
			}
		}
		known = live
		time.Sleep(10 * time.Millisecond)
	}
	work.Wait()
	r.dials, r.joined = dials.Load(), joined.Load()-int32(pipes)
	r.suspensions = e.client.Stats().Suspensions + e.server.Stats().Suspensions
	for i, c := range []*Conn{e.client, e.server} {
		r.again += c.Diagnostics().BytesReinjected
		if c.closingNow() {
			t.Errorf("end %d closed: %v", i, c.err)
		}
	}
	return r
}

func lagStep(to, until time.Duration) func(time.Duration) time.Duration {
	return func(at time.Duration) time.Duration {
		if at < until {
			return to
		}
		return 10 * time.Millisecond
	}
}

// lagWander takes another round trip from 0.3 to 3 s every 1 to 5 s.
func lagWander(seed uint64) func(time.Duration) time.Duration {
	rng := rand.New(rand.NewPCG(seed, 1))
	var ends []time.Duration
	var rtts []time.Duration
	for at := time.Duration(0); at < 4*time.Minute; {
		at += time.Second + time.Duration(rng.Int64N(int64(4*time.Second)))
		ends = append(ends, at)
		rtts = append(rtts, 300*time.Millisecond+time.Duration(rng.Int64N(int64(2700*time.Millisecond))))
	}
	return func(at time.Duration) time.Duration {
		i, _ := slices.BinarySearch(ends, at)
		return rtts[min(i, len(rtts)-1)]
	}
}

// lagSeeds is how many runs each case makes.
const lagSeeds = 1

// A path whose round trip jumps or wanders still delivers: no session suspends
// over it or ends, all data arrives, and its last pipe is not given up.
func TestPathLag(t *testing.T) {
	if israce.On {
		t.Skip("a long simulation: runs without the race detector")
	}
	for _, c := range []struct {
		name   string
		length time.Duration
		rtt    func(seed uint64) func(time.Duration) time.Duration
	}{
		{"stays", time.Minute, func(uint64) func(time.Duration) time.Duration { return lagStep(2400*time.Millisecond, time.Hour) }},
		{"wanders", 2 * time.Minute, lagWander},
		{"returns", time.Minute, func(uint64) func(time.Duration) time.Duration { return lagStep(2400*time.Millisecond, 5*time.Second) }},
	} {
		for pipes := 1; pipes <= 2; pipes++ {
			for _, steady := range []bool{true, false} {
				for _, lossy := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/pipes%d/steady=%t/loss=%t", c.name, pipes, steady, lossy), func(t *testing.T) {
						var all []lagResult
						for seed := range uint64(lagSeeds) {
							synctest.Test(t, func(t *testing.T) {
								var loss *rand.Rand
								if lossy {
									loss = rand.New(rand.NewPCG(seed, 2))
								}
								all = append(all, runLag(t, pipes, steady, c.length, loss, c.rtt(seed)))
							})
						}
						for seed, r := range all {
							t.Logf("%d: %d dials, %d joined, ended at %v, %d at once, %d suspensions, longest stall %v and answer %v, %d bytes again, %d held",
								seed, r.dials, r.joined, r.ended, r.most, r.suspensions, r.stall, r.answer, r.again, r.memory)
							if r.suspensions != 0 {
								t.Errorf("suspended %d times", r.suspensions)
							}
							// Without loss the pipes still deliver, in order.
							if !lossy && pipes == 1 && len(r.ended) != 0 {
								t.Errorf("gave up pipes that deliver at %v", r.ended)
							}
						}
					})
				}
			}
		}
	}
}

// Answers that are late now and then replace no pipe and suspend nothing. Each
// may cost a dial, for at first it looks like an outage.
func TestPathSpikes(t *testing.T) {
	for _, late := range []time.Duration{2400 * time.Millisecond, 3600 * time.Millisecond} {
		for _, every := range []int{1, 4, 20} {
			t.Run(fmt.Sprintf("%v/every %d", late, every), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					t.Cleanup(func() { time.Sleep(time.Minute) })
					var rtt atomic.Int64
					rtt.Store(int64(10 * time.Millisecond))
					path := &lagPath{start: time.Now(), rtt: func(time.Duration) time.Duration { return time.Duration(rtt.Load()) }}
					e, dials := lagEnv(t, path, 1)
					st, err := e.client.OpenBi(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					go func() {
						far, err := e.server.AcceptBi(t.Context())
						if err == nil {
							_, _ = io.Copy(far, far)
							_ = far.Close()
						}
					}()
					var worst time.Duration
					b := make([]byte, 1)
					for i := range 400 {
						rtt.Store(int64(10 * time.Millisecond))
						if i >= 100 && i%every == 0 {
							rtt.Store(int64(late))
						}
						asked := time.Now()
						if _, err := st.Write([]byte{byte(i)}); err != nil {
							t.Fatal(err)
						}
						if _, err := io.ReadFull(st, b); err != nil || b[0] != byte(i) {
							t.Fatalf("answer %d: %v", i, err)
						}
						worst = max(worst, time.Since(asked))
						time.Sleep(200 * time.Millisecond)
					}
					_ = st.Close()
					t.Logf("%d dials, worst answer %v", dials.Load(), worst)
					for _, c := range []*Conn{e.client, e.server} {
						p, ok := c.Pipe(0)
						if n := c.Stats().Suspensions; n != 0 || !ok || !p.Stats().EndedAt.IsZero() {
							t.Errorf("suspended %d times, first pipe there %t", n, ok)
						}
					}
				})
			})
		}
	}
}
