package zmuxws

import (
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go/internal/budgettest"
)

func TestAdapterGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) { s, c, _ := countedPair(t); budgettest.Adapter(t, c, s) })
}
