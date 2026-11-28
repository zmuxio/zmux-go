package segment

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/shaping"
)

func TestCompileRejectsOtherVersions(t *testing.T) {
	for _, v := range []uint32{0, 2} {
		if _, err := Compile(v, shaping.ProfileLimits{}, nil); !errors.Is(err, ErrVersion) {
			t.Fatalf("Compile(%d): %v", v, err)
		}
	}
}
