package zmux

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/core"
)

// DatagramSendBytes: zero is the 1 MiB default, a value sets the bound,
// a negative value is the configuration error.
func TestConfigDatagramSendBytes(t *testing.T) {
	for _, c := range []struct {
		set, want int64
		bad       bool
	}{{0, 1 << 20, false}, {4096, 4096, false}, {-1, 0, true}} {
		cc, err := (&Config{Datagram: DatagramConfig{SendBytes: c.set}}).coreConfig(core.RoleInitiator, core.RoleInitiator)
		if c.bad {
			if !errors.Is(err, ErrInvalidConfig) {
				t.Errorf("DatagramSendBytes %d: %v, want ErrInvalidConfig", c.set, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("DatagramSendBytes %d: %v", c.set, err)
			continue
		}
		if int64(cc.DatagramSendBytes) != c.want {
			t.Errorf("DatagramSendBytes %d: %d, want %d", c.set, cc.DatagramSendBytes, c.want)
		}
	}
}
