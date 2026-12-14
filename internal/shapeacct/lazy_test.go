package shapeacct

import (
	"reflect"
	"testing"

	"github.com/zmuxio/zmux-go/shaping"
)

func TestLightweightHistory(t *testing.T) {
	for _, accepted := range []bool{true, false} {
		var eager, lazy Book
		budget := shaping.Lightweight()
		eager.Install(&budget, &shaping.Limits{})
		lazy.StartLightweight()
		left, right := NewScope(), NewScope()
		for i, b := range []*Book{&eager, &lazy} {
			sc := []*Scope{left, right}[i]
			b.Attach(sc)
			for _, sec := range []int64{0, 1, 3, 15, 60, 61} {
				b.At(uint64(sec)*1_000_000, sec)
				b.Ordinary(sc, sec, 10000, sec == 60)
				b.Earn(sc, 100)
			}
			if i == 1 && (!b.lazy || len(b.dir.all) > 0) {
				t.Fatal("premature account creation")
			}
			b.Install(nil, &shaping.Limits{})
			b.Early(sc, accepted)
			b.At(62_000_000, 62)
			b.Install(&budget, &shaping.Limits{})
		}
		if !reflect.DeepEqual(lazy.Readings(nil), eager.Readings(nil)) || !reflect.DeepEqual(lazy.Readings(right), eager.Readings(left)) || lazy.Earned() != eager.Earned() {
			t.Errorf("history differs for early verdict %v", accepted)
		}
	}
}
