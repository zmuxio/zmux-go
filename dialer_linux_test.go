//go:build linux && !386

package zmux

import (
	"bytes"
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

func TestDialerControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	addr := ln.Addr().String()
	denied := errors.New("setup failed")
	var failed syscall.RawConn
	d := &net.Dialer{Control: func(_, _ string, r syscall.RawConn) error { failed = r; return denied }}
	if _, err = DialTLS(ctx, "tcp", addr, nil, DialOptions{Dialer: d}); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if failed.Control(func(uintptr) {}) == nil {
		t.Fatal("failed socket still open")
	}
	var setup error
	d.ControlContext = func(_ context.Context, _, _ string, r syscall.RawConn) error {
		return r.Control(func(fd uintptr) {
			if _, e := syscall.Getpeername(int(fd)); !errors.Is(e, syscall.ENOTCONN) {
				t.Errorf("before connect: %v", e)
			}
			setup = syscall.SetsockoptString(int(fd), syscall.IPPROTO_TCP, syscall.TCP_CONGESTION, "reno")
		})
	}
	p, err := Dial(ctx, "tcp", addr, DialOptions{Dialer: d})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.R.Close() }()
	if setup != nil {
		t.Skipf("reno unavailable: %v", setup)
	}
	raw, err := p.R.(*net.TCPConn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	err = raw.Control(func(fd uintptr) {
		var buf [16]byte
		n := uint32(len(buf))
		_, _, errno := syscall.Syscall6(syscall.SYS_GETSOCKOPT, fd, syscall.IPPROTO_TCP, syscall.TCP_CONGESTION, uintptr(unsafe.Pointer(&buf[0])), uintptr(unsafe.Pointer(&n)), 0)
		if errno != 0 || string(bytes.TrimRight(buf[:], "\x00")) != "reno" {
			t.Errorf("TCP_CONGESTION: %q %v", buf, errno)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err = Dial(ctx, "tcp", addr, DialOptions{Dialer: d}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
