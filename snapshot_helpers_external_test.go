package zmux_test

import "github.com/zmuxio/zmux-go"

func snapshotOf(c *zmux.Conn) (s zmux.ConnSnapshot) {
	c.Snapshot(&s)
	return s
}
