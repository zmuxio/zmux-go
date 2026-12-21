package zmux

import (
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
)

// skewClock reads ahead of its fake by skew: a checker that runs late
// sees a time past the deadline before the deadline timer has fired.
type skewClock struct {
	*timeshim.Fake
	skew atomic.Int64
}

func (c *skewClock) Now() time.Time { return c.Fake.Now().Add(time.Duration(c.skew.Load())) }
