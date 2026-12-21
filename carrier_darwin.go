package zmux

import (
	"syscall"
	"time"
	"unsafe"
)

const tcpNotsentLowat = 0x201 // TCP_NOTSENT_LOWAT

// setNotsentLowat sets TCP_NOTSENT_LOWAT to n, at most the send buffer:
// a mark above it would let the buffer, not the mark, bound the unsent
// bytes.
func setNotsentLowat(fd uintptr, n int) error {
	if sb, err := syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF); err == nil && sb > 0 && n > sb {
		n = sb
	}
	return syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotsentLowat, n)
}

// tcpMinRTT: Darwin's TCP_CONNECTION_INFO reports only a smoothed RTT in
// milliseconds, which is not a minimum.
func tcpMinRTT(_ uintptr) (time.Duration, bool) { return 0, false }

// countsUnsent: the platform reports no count of unsent bytes alone.
func (tcpInfo) countsUnsent() bool { return false }

// tcpUnsent: the platform reports no count of unsent bytes alone.
func tcpUnsent(_ uintptr) (uint64, bool) { return 0, false }

// FIONREAD reports the readable TCP prefix without consuming it.
func tcpUnread(fd uintptr) int {
	var n int32
	_, _, err := syscall.Syscall(syscall.SYS_IOCTL, fd, 0x4004667f, uintptr(unsafe.Pointer(&n)))
	if err != 0 {
		return 0
	}
	return int(max(n, 0))
}
