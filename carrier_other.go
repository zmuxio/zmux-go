//go:build !linux && !darwin && !windows

package zmux

import (
	"time"
)

const hasLowWater = false

func (*tcpQuery) setMark(uintptr) {}

func tcpMinRTT(_ uintptr) (time.Duration, bool) { return 0, false }

func tcpUnsent(uintptr) (uint64, bool) { return 0, false }

func tcpUnread(uintptr) int { return 0 }
