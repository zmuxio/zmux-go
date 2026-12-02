// Package recordtest supplies transactional cursors for test shapers with
// value state. Draw must only mutate its private state.
package recordtest

import "github.com/zmuxio/zmux-go/shaping"

type cursor[T any] struct {
	owner       *T
	work, first T
	draw        func(*T, *shaping.RecordView, *shaping.RecordPlan)
	n           int
}

func Begin[T any](owner *T, draw func(*T, *shaping.RecordView, *shaping.RecordPlan)) shaping.RecordCursor {
	return &cursor[T]{owner: owner, work: *owner, draw: draw}
}

func (c *cursor[T]) Sample(v shaping.RecordView) (p shaping.RecordPlan) {
	c.draw(&c.work, &v, &p)
	c.n++
	if c.n == 1 {
		c.first = c.work
	}
	return p
}

func (c *cursor[T]) Finish(n int) {
	switch n {
	case 0:
	case c.n:
		*c.owner = c.work
	case 1:
		*c.owner = c.first
	default:
		panic("invalid test record prefix")
	}
}
