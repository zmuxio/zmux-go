// Package streamref shares a stream's single private handle across drivers.
package streamref

type Stream[H any] struct{ h *H }

func New[H any](h *H) *Stream[H] { return &Stream[H]{h} }

func Get[H any, S ~struct{ h *H }](s *S) *H {
	if s == nil {
		return nil
	}
	return Stream[H](*s).h
}
