package seal_test

import "github.com/zmuxio/zmux-go"

func allPipes(c *zmux.Conn) []zmux.PipeStats {
	var s zmux.ConnSnapshot
	c.Snapshot(&s)
	return s.Pipes
}
