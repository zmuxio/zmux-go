package zmux

import (
	"syscall"
	"time"
	"unsafe"
)

const tcpNotsentLowat = 0x201 // TCP_NOTSENT_LOWAT

// tcpMinRTT: Darwin's TCP_CONNECTION_INFO reports only a smoothed RTT in
// milliseconds, which is not a minimum.
func tcpMinRTT(_ uintptr) (time.Duration, bool) { return 0, false }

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
