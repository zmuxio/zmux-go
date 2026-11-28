package join

import "testing"

func TestItemFor(t *testing.T) {
	for _, c := range []struct {
		gap, room, want int
		ok              bool
	}{
		{0, 100, 0, false},
		{5, 1, 0, false},
		{2, 100, 0, true},
		{5, 100, 3, true},
		{200, 100, 97, true},
	} {
		v, ok := ItemFor(c.gap, c.room)
		if v != c.want || ok != c.ok {
			t.Fatalf("ItemFor(%d, %d) = %d, %v; want %d, %v", c.gap, c.room, v, ok, c.want, c.ok)
		}
		if ok && ItemSize(v) > c.room {
			t.Fatalf("ItemFor(%d, %d) overflows room", c.gap, c.room)
		}
	}
}
