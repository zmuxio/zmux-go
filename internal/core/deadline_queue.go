package core

// Deadline is an indexed timer entry. Its owner reuses it for every update.
// Queue operations and the associated protocol state share one lock.
type Deadline[T any] struct {
	Value T
	Order int // ordering among entries with the same instant
	at    Time
	index int // one plus the queue index, or zero when disarmed
}

// DeadlineQueue stores at most one entry per owner and deadline reason.
type DeadlineQueue[T any] struct {
	entries *deadlineHeap[T]
}

func (q *DeadlineQueue[T]) Next() Time {
	if d := q.Peek(); d != nil {
		return d.at
	}
	return Never
}

func (q *DeadlineQueue[T]) Peek() *Deadline[T] {
	if q.entries == nil || len(*q.entries) == 0 {
		return nil
	}
	return (*q.entries)[0]
}

func (q *DeadlineQueue[T]) Set(d *Deadline[T], at Time) {
	if at == Never {
		q.Cancel(d)
		return
	}
	if d.index == 0 {
		d.at = at
		if q.entries == nil {
			q.entries = new(deadlineHeap[T])
		}
		*q.entries = append(*q.entries, d)
		q.entries.up(len(*q.entries) - 1)
	} else if d.at != at {
		d.at = at
		q.entries.fix(d.index - 1)
	}
}

func (q *DeadlineQueue[T]) Cancel(d *Deadline[T]) {
	if d.index != 0 {
		*q.entries = q.entries.remove(d.index - 1)
	}
}

func (q *DeadlineQueue[T]) PopDue(now Time) *Deadline[T] {
	if q.entries != nil && len(*q.entries) > 0 && (*q.entries)[0].at <= now {
		d := (*q.entries)[0]
		*q.entries = q.entries.remove(0)
		return d
	}
	return nil
}

func (q *DeadlineQueue[T]) Clear() {
	if q.entries == nil {
		return
	}
	for _, d := range *q.entries {
		d.index = 0
	}
	q.entries = nil
}

// deadlineHeap is a binary heap whose entries know their index. An entry
// moves through a hole, which writes each passed index once.
type deadlineHeap[T any] []*Deadline[T]

func (d *Deadline[T]) before(e *Deadline[T]) bool {
	return d.at < e.at || d.at == e.at && d.Order < e.Order
}

func (h deadlineHeap[T]) put(i int, d *Deadline[T]) {
	h[i], d.index = d, i+1
}

func (h deadlineHeap[T]) up(i int) {
	d := h[i]
	for i > 0 {
		parent := (i - 1) / 2
		if !d.before(h[parent]) {
			break
		}
		h.put(i, h[parent])
		i = parent
	}
	h.put(i, d)
}

func (h deadlineHeap[T]) fix(i int) {
	d, from := h[i], i
	for {
		child := 2*i + 1
		if child >= len(h) {
			break
		}
		if child+1 < len(h) && h[child+1].before(h[child]) {
			child++
		}
		if !h[child].before(d) {
			break
		}
		h.put(i, h[child])
		i = child
	}
	h.put(i, d)
	if i == from {
		h.up(i)
	}
}

// remove returns the heap without entry i.
func (h deadlineHeap[T]) remove(i int) deadlineHeap[T] {
	last := len(h) - 1
	d, moved := h[i], h[last]
	h[last] = nil
	rest := h[:last]
	if i != last {
		rest[i] = moved
		rest.fix(i)
	}
	d.index = 0
	return shrinkSlice(rest)
}
