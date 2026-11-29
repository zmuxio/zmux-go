//go:build !linux && !darwin && !windows

package zmux

import (
	"errors"
	"time"
)

func setNotsentLowat(uintptr, int) error { return errors.ErrUnsupported }

func tcpMinRTT(_ uintptr) (time.Duration, bool) { return 0, false }

// tcpUnsent: the platform reports no count of unsent bytes alone.
const tcpBacklog = false

func tcpUnsent(uintptr) (uint64, bool) { return 0, false }
