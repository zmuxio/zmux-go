package helpers

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

func TestMain(m *testing.M) { leakcheck.Main(m) }
