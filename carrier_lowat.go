//go:build linux || darwin

package zmux

import "syscall"

const hasLowWater = true

func (q *tcpQuery) setMark(fd uintptr) {
	limit, err := syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
	if err != nil {
		return
	}
	q.applyMark(limit, func(n int) error {
		return syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotsentLowat, n)
	})
}
