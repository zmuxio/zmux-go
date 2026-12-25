package zmux

import (
	"context"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// Core and the accessors below are reached only through internal streamref.
// The relay shares the original stream signals, clock and session transaction boundaries.
func (h *handle) Core() *core.Session                              { return h.c.s }
func (h *handle) Stream() *core.Stream                             { return h.st }
func (h *handle) Locked(f func())                                  { h.c.locked(f) }
func (h *handle) Peek(f func())                                    { h.c.peek(f) }
func (h *handle) Now() core.Time                                   { return h.c.clk.now() }
func (h *handle) AfterFuncAt(t core.Time, f func()) timeshim.Timer { return h.c.clk.afterFuncAt(t, f) }
func (h *handle) ReadSignal() *core.Signal                         { return &h.rsig }
func (h *handle) WriteSignal() *core.Signal                        { return &h.wsig }
func (h *handle) DatagramSignal() *core.Signal                     { return h.dsig }
func (h *handle) Claim() *streamref.Claim                          { return &h.claim }
func (h *handle) APIError(err error) error                         { return apiErr(err) }
func (h *handle) ValidateOptions(o DatagramSendOptions) error      { return o.validate() }
func (h *handle) Options(o DatagramSendOptions) core.DatagramOptions {
	return h.c.clk.datagramOptions(o)
}
func (h *handle) Admit(ctx context.Context, req core.DatagramRequest, members []core.DatagramGroupMember, total int, tally *streamref.Tally, writable bool) (core.DatagramAdmission, error) {
	return h.c.admitDatagramBatch(ctx, req, members, total, tally, writable)
}
func (h *handle) Representation(p PacketPolicy) core.DatagramRepresentation {
	return p.representation()
}
func (h *handle) PassDatagrams() { h.c.passDatagrams(nil) }
func (h *handle) Session() *Conn { return h.c }
func (h *handle) WaitStop(ctx context.Context) error {
	_, err := h.waitOn(ctx, waitWrite, func() (bool, error) { return false, h.c.s.WriteErrOf(h.st) }, nil)
	return err
}
