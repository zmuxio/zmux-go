package zmux

import (
	"encoding/binary"
	"errors"
	"syscall"
	"time"
	"unsafe"
)

// Windows has no TCP_NOTSENT_LOWAT: the carrier queue limiter paces such
// carriers.
func setNotsentLowat(uintptr, int) error { return errors.ErrUnsupported }

const sioTCPInfo = 0xD8000027 // SIO_TCP_INFO

// tcpMinRTT reads MinRttUs of TCP_INFO_v0 through WSAIoctl.
func tcpMinRTT(fd uintptr) (time.Duration, bool) {
	var version uint32 // TCP_INFO_v0
	var info [88]byte
	var n uint32
	err := syscall.WSAIoctl(syscall.Handle(fd), sioTCPInfo, (*byte)(unsafe.Pointer(&version)), 4,
		&info[0], uint32(len(info)), &n, nil, 0)
	if err != nil || n < 28 {
		return 0, false
	}
	us := binary.NativeEndian.Uint32(info[24:])
	return time.Duration(us) * time.Microsecond, us > 0 && us != ^uint32(0)
}

// countsUnsent: the platform reports no count of unsent bytes alone.
func (tcpInfo) countsUnsent() bool { return false }

func tcpUnsent(uintptr) (uint64, bool) { return 0, false }

func tcpUnread(fd uintptr) int {
	const fionread = 0x4004667f
	var n int32
	var returned uint32
	if syscall.WSAIoctl(syscall.Handle(fd), fionread, nil, 0, (*byte)(unsafe.Pointer(&n)), 4, &returned, nil, 0) != nil {
		return 0
	}
	return int(max(n, 0))
}
