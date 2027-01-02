package zmux

import (
	"reflect"
	"strings"
	"testing"
)

// Every exported method on a nil or zero session, stream, pipe, listener
// or listener adapter reports it as closed instead of panicking.
func TestNilReceivers(t *testing.T) {
	for _, v := range []any{(*Conn)(nil), (*Stream)(nil), (*SendStream)(nil), (*ReceiveStream)(nil), (*Pipe)(nil),
		Membership{}, Security{}, Shaping{}, Tuning{}, Observation{},
		(*PipeAdapter)(nil), &PipeAdapter{}, (*ConnAdapter)(nil), &ConnAdapter{},
		(*Listener)(nil), (*ListenerAdapter)(nil),
		&Conn{}, &Stream{}, &SendStream{}, &ReceiveStream{}, &Pipe{}, &Listener{}, &ListenerAdapter{}} {
		rv := reflect.ValueOf(v)
		for i := range rv.NumMethod() {
			m := rv.Type().Method(i)
			if strings.HasPrefix(m.Name, "Interop") {
				continue
			}
			args := make([]reflect.Value, m.Type.NumIn()-1)
			for j := range args {
				args[j] = reflect.Zero(m.Type.In(j + 1))
				if args[j].Type() == reflect.TypeFor[*ConnSnapshot]() {
					args[j] = reflect.ValueOf(new(ConnSnapshot))
				}
			}
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("%T.%s: %v", v, m.Name, r)
					}
				}()
				rv.Method(i).Call(args)
			}()
		}
	}
}
