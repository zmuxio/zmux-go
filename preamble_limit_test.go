package zmux

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

func TestPreambleTooLarge(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	c, s := pair(t, a, b, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var tl *PreambleTooLargeError
	if err := st.SetPreamble(make([]byte, 5000)); !errors.As(err, &tl) || tl.Max != 4096 || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("SetPreamble = %v, want max 4096", err)
	}
	if err := st.AddPreambleTLV(0x1000, make([]byte, 5000)); !errors.As(err, &tl) {
		t.Fatalf("AddPreambleTLV = %v", err)
	}
	if err := st.SetPreamble([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	in, err := s.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(in.Preamble()) != "hello" {
		t.Fatalf("preamble %q", in.Preamble())
	}
}

// A zero MaxPreamble selects the default.
func TestDefaultMaxPreamble(t *testing.T) {
	cc, err := (&Config{}).coreSettings(core.RoleInitiator, core.RoleInitiator)
	if err != nil {
		t.Fatal(err)
	}
	if cc.Local.Preamble != DefaultMaxPreamble {
		t.Fatalf("Preamble %d, want %d", cc.Local.Preamble, DefaultMaxPreamble)
	}
}

// Config.MaxPreamble lets the peer's streams carry longer metadata.
func TestMaxPreambleConfigured(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	c, s := pair(t, a, b, nil, &Config{MaxPreamble: 8160})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := c.OpenUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info := make([]byte, 8000)
	if err = st.SetPreamble(info); err != nil {
		t.Fatal(err)
	}
	if err = st.Close(); err != nil {
		t.Fatal(err)
	}
	in, err := s.AcceptUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(in.Preamble()); got != len(info) {
		t.Fatalf("%d bytes of open info, want %d", got, len(info))
	}
	if _, err = (&Config{MaxPreamble: 8161}).coreSettings(core.RoleInitiator, core.RoleInitiator); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("MaxPreamble above the protocol's: %v", err)
	}
}
