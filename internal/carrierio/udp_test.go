package carrierio

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

type ctxConn struct{ ctx context.Context }

func (c ctxConn) Context() context.Context { return c.ctx }

// closedSocket reports whether pc was closed.
func closedSocket(pc net.PacketConn) bool {
	_, err := pc.WriteTo([]byte{0}, pc.LocalAddr())
	return errors.Is(err, net.ErrClosed)
}

// DialPacket refuses an address with no host, and closes the socket when
// the dial fails and once a dialled connection ends.
func TestDialPacketOwnsSocket(t *testing.T) {
	ctx := t.Context()
	_, _, err := DialPacket(ctx, ":443", nil, func(context.Context, net.PacketConn, net.Addr) (ctxConn, error) {
		t.Fatal("dialled with no host")
		return ctxConn{}, nil
	})
	if err == nil {
		t.Fatal("an address with no host")
	}
	errDial := errors.New("dial failed")
	var sock net.PacketConn
	_, _, err = DialPacket(ctx, "127.0.0.1:9", nil, func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		sock = pc
		return ctxConn{}, errDial
	})
	if !errors.Is(err, errDial) {
		t.Fatal(err)
	}
	if !closedSocket(sock) {
		t.Fatal("the socket of a failed dial is open")
	}
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	_, done, err := DialPacket(cctx, "127.0.0.1:9", nil, func(_ context.Context, pc net.PacketConn, dst net.Addr) (ctxConn, error) {
		if !pc.LocalAddr().(*net.UDPAddr).IP.Equal(net.IPv4(127, 0, 0, 1)) || dst.String() != "127.0.0.1:9" {
			t.Errorf("socket %v for %v", pc.LocalAddr(), dst)
		}
		sock = pc
		return ctxConn{cctx}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if closedSocket(sock) {
		t.Error("the socket of a live connection is closed")
	}
	cancel()
	<-done
	if !closedSocket(sock) {
		t.Fatal("the socket of an ended connection is open")
	}
}

// A loopback destination gets a socket bound to the loopback address of
// its family, any other destination the wildcard of its family.
func TestDialPacketLoopbackLocal(t *testing.T) {
	for _, tc := range []struct{ dst, local string }{
		{"127.0.0.1:9", "127.0.0.1"},
		{"127.0.0.2:9", "127.0.0.1"},
		{"[::1]:9", "::1"},
		{"192.0.2.1:9", "0.0.0.0"},
	} {
		socket, err := udpSocket(t.Context(), netip.MustParseAddrPort(tc.dst), nil)
		if err != nil {
			if tc.local == "::1" {
				t.Logf("%s: %v (no IPv6 loopback)", tc.dst, err)
				continue
			}
			t.Fatal(err)
		}
		got := socket.LocalAddr().(*net.UDPAddr).IP
		_ = socket.Close()
		if !got.Equal(net.ParseIP(tc.local)) {
			t.Errorf("%s: local %v, want %s", tc.dst, got, tc.local)
		}
	}
}

func TestDialPacketCancellation(t *testing.T) {
	ip := netip.AddrFrom4([4]byte{127, 0, 0, 1})
	t.Run("single", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var late net.PacketConn
		_, _, err := dialResolved(ctx, "single", []netip.Addr{ip}, 0, nil, func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
			late = pc
			cancel()
			return ctxConn{ctx}, nil
		})
		if !errors.Is(err, context.Canceled) || late == nil || !closedSocket(late) {
			t.Fatalf("synchronous close: %v, %v", late, err)
		}
	})
	t.Run("race", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			returned := make(chan struct{})
			var sockets [2]net.PacketConn
			_, _, err := dialResolved(ctx, "race", []netip.Addr{ip, ip.Next()}, 0, nil, func(_ context.Context, pc net.PacketConn, dst net.Addr) (ctxConn, error) {
				if dst.(*net.UDPAddr).AddrPort().Addr().Unmap() == ip {
					sockets[0] = pc
				} else {
					sockets[1] = pc
					cancel()
				}
				<-returned
				return ctxConn{ctx}, nil
			})
			close(returned)
			// A losing attempt still owns its socket until its goroutine exits.
			synctest.Wait()
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			for i, pc := range sockets {
				if pc == nil || !closedSocket(pc) {
					t.Errorf("socket %d still open after cancellation", i)
				}
			}
		})
	})
}

func TestDialPacketFallback(t *testing.T) {
	ips, port, err := resolveUDP(t.Context(), net.JoinHostPort("localhost", "0"), net.DefaultResolver)
	if err != nil || port != 0 || len(ips) == 0 {
		t.Fatal(ips, port, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var previous net.PacketConn
	_, done, err := dialResolved(ctx, "localhost", []netip.Addr{ips[0], ips[0]}, port, nil, func(_ context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		if previous == nil {
			previous = pc
			return ctxConn{}, net.ErrClosed
		}
		if !closedSocket(previous) {
			t.Error("first socket still open")
		}
		return ctxConn{ctx}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	<-done
}

func TestAddressRace(t *testing.T) {
	for _, deadline := range []time.Duration{0, time.Second} {
		t.Run(deadline.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if deadline > 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, deadline)
					defer stop()
				}
				ips := []netip.Addr{netip.IPv6Loopback(), netip.AddrFrom4([4]byte{127, 0, 0, 1})}
				first := make(chan context.Context, 1)
				started := make(chan time.Duration, 1)
				start := time.Now()
				result := make(chan error, 1)
				go func() {
					_, _, err := dialResolved(ctx, "race", ips, 0, nil, func(attempt context.Context, _ net.PacketConn, dst net.Addr) (ctxConn, error) {
						if dst.(*net.UDPAddr).IP.To4() == nil {
							first <- attempt
							<-attempt.Done()
							return ctxConn{}, attempt.Err()
						}
						started <- time.Since(start)
						return ctxConn{ctx}, nil
					})
					result <- err
				}()
				synctest.Wait()
				if len(first) == 0 {
					cancel()
					if err := <-result; err != nil && !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
					t.Skip("IPv6 unavailable")
				}
				attempt := <-first
				if end, ok := attempt.Deadline(); ok != (deadline != 0) || ok && end.Sub(start) != deadline {
					t.Error("attempt shortened the shared deadline")
				}
				synctest.Sleep(250 * time.Millisecond)
				synctest.Wait()
				select {
				case elapsed := <-started:
					if elapsed != 250*time.Millisecond {
						t.Errorf("fallback started at %v", elapsed)
					}
					if err := <-result; err != nil || attempt.Err() == nil {
						t.Errorf("winner=%v loser=%v", err, attempt.Err())
					}
				default:
					cancel()
					if err := <-result; !errors.Is(err, context.Canceled) {
						t.Errorf("dial after cancellation: %v", err)
					}
					t.Error("fallback did not start at stagger")
				}
			})
		})
	}
}

func TestAddressLateSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var first, second net.PacketConn
		ip := netip.AddrFrom4([4]byte{127, 0, 0, 1})
		gate := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			_, _, err := dialResolved(ctx, "late", []netip.Addr{ip, ip.Next(), ip.Next().Next()}, 0, nil, func(_ context.Context, pc net.PacketConn, addr net.Addr) (ctxConn, error) {
				switch addr.(*net.UDPAddr).AddrPort().Addr().Unmap() {
				case ip:
					first = pc
					<-gate
				case ip.Next():
					second = pc
				default:
					t.Error("started another address after success")
				}
				return ctxConn{ctx}, nil
			})
			result <- err
		}()
		synctest.Wait()
		synctest.Sleep(250 * time.Millisecond)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		close(gate)
		synctest.Wait()
		if !closedSocket(first) || closedSocket(second) {
			t.Fatal("wrong socket survived race")
		}
		cancel()
		synctest.Wait()
		if !closedSocket(second) {
			t.Fatal("winner leaked socket")
		}
	})
}

func TestPacketControlEachAddress(t *testing.T) {
	var calls atomic.Int32
	denied := errors.New("denied")
	d := &net.Dialer{Control: func(_, _ string, _ syscall.RawConn) error { calls.Add(1); return denied }}
	ip := netip.MustParseAddr("127.0.0.1")
	_, _, err := dialResolved(t.Context(), "race", []netip.Addr{ip, ip.Next()}, 9, d, func(context.Context, net.PacketConn, net.Addr) (ctxConn, error) { panic("dial after failure") })
	if !errors.Is(err, denied) || calls.Load() != 2 {
		t.Fatalf("calls %d: %v", calls.Load(), err)
	}
}

func TestDialPacketDialer(t *testing.T) {
	d := &net.Dialer{LocalAddr: &net.UDPAddr{IP: net.IPv6unspecified}, Timeout: time.Minute, Deadline: time.Now().Add(time.Hour)}
	limit := time.Now().Add(2 * time.Minute)
	stop := errors.New("stop")
	_, _, err := DialPacket(t.Context(), "127.0.0.1:9", d, func(ctx context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
		if !pc.LocalAddr().(*net.UDPAddr).IP.IsUnspecified() {
			t.Errorf("local address = %v", pc.LocalAddr())
		}
		if deadline, ok := ctx.Deadline(); !ok || deadline.After(limit) {
			t.Errorf("deadline = %v", deadline)
		}
		return ctxConn{}, stop
	})
	if !errors.Is(err, stop) {
		t.Fatal(err)
	}
	unexpected := func(context.Context, net.PacketConn, net.Addr) (ctxConn, error) { panic("unexpected handshake") }
	d.Deadline = time.Now().Add(-time.Second)
	if _, _, err = DialPacket(t.Context(), "127.0.0.1:9", d, unexpected); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	for _, local := range []net.Addr{&net.TCPAddr{}, &net.UDPAddr{IP: net.IPv6loopback}} {
		if _, _, err = DialPacket(t.Context(), "127.0.0.1:9", &net.Dialer{LocalAddr: local}, unexpected); err == nil {
			t.Fatalf("accepted %v", local)
		}
	}
	var called atomic.Bool
	resolver := &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		called.Store(true)
		return nil, stop
	}}
	if _, _, err = DialPacket(t.Context(), "setup.invalid.:9", &net.Dialer{Resolver: resolver}, unexpected); err == nil || !called.Load() {
		t.Fatalf("resolver called = %t, error = %v", called.Load(), err)
	}
}

func freeUDPPort(t *testing.T) int {
	t.Helper()
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = pc.Close() }()
	return pc.LocalAddr().(*net.UDPAddr).Port
}

// A fixed local port is released by an unresponsive address before the next
// address of its family binds it.
func TestFixedPortTriesNextAddress(t *testing.T) {
	local := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: freeUDPPort(t)}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		ip := netip.AddrFrom4([4]byte{127, 0, 0, 1})
		var previous net.PacketConn
		_, done, err := dialResolved(ctx, "fixed", []netip.Addr{ip, ip.Next()}, 9, &net.Dialer{LocalAddr: local}, func(attempt context.Context, pc net.PacketConn, _ net.Addr) (ctxConn, error) {
			if previous == nil {
				previous = pc
				<-attempt.Done()
				return ctxConn{}, attempt.Err()
			}
			if !closedSocket(previous) || pc.LocalAddr().(*net.UDPAddr).Port != local.Port {
				t.Errorf("second socket %v overlaps the first", pc.LocalAddr())
			}
			return ctxConn{ctx}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		<-done
	})
}

func TestFixedPortRacesFamilies(t *testing.T) {
	probe, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skip("IPv6 unavailable")
	}
	_ = probe.Close()
	d := &net.Dialer{LocalAddr: &net.UDPAddr{Port: freeUDPPort(t)}}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := time.Now()
		var v6 atomic.Int32
		ips := []netip.Addr{netip.IPv6Loopback(), netip.IPv6Loopback(), netip.AddrFrom4([4]byte{127, 0, 0, 1})}
		_, done, err := dialResolved(ctx, "families", ips, 9, d, func(attempt context.Context, _ net.PacketConn, dst net.Addr) (ctxConn, error) {
			if dst.(*net.UDPAddr).IP.To4() == nil {
				v6.Add(1)
				<-attempt.Done()
				return ctxConn{}, attempt.Err()
			}
			return ctxConn{ctx}, nil
		})
		if err != nil || time.Since(start) != RaceStagger {
			t.Fatalf("after %v: %v", time.Since(start), err)
		}
		cancel()
		<-done
		synctest.Wait()
		if v6.Load() != 1 {
			t.Fatalf("IPv6 attempts = %d", v6.Load())
		}
	})
}

func TestLocalAddressSelectsFamily(t *testing.T) {
	d := &net.Dialer{LocalAddr: &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}}
	refused := errors.New("refused")
	dial := func(context.Context, net.PacketConn, net.Addr) (ctxConn, error) { return ctxConn{}, refused }
	v4, v6 := netip.AddrFrom4([4]byte{127, 0, 0, 1}), netip.IPv6Loopback()
	if _, _, err := dialResolved(t.Context(), "mixed", []netip.Addr{v4, v6}, 9, d, dial); !errors.Is(err, refused) {
		t.Fatalf("dial error hidden by %v", err)
	}
	_, _, err := dialResolved(t.Context(), "none", []netip.Addr{v6, v6}, 9, d, dial)
	if mismatch, ok := errors.AsType[*net.AddrError](err); !ok || mismatch.Err != errLocalFamily {
		t.Fatalf("no usable address: %v", err)
	}
}
