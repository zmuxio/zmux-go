package core

import (
	"bytes"
	"os"
	"strings"
	"testing"
)

// TestSendAccounting drives both real schedulers, estimators and flow
// controllers over serialising links. The writer always has a 32 MiB
// request outstanding except in the explicit 64 KiB variants. Only virtual time enters the result.
func TestSendAccounting(t *testing.T) {
	if os.Getenv("ZMUX_SEND_SIM") == "" {
		t.Skip("set ZMUX_SEND_SIM for large transfers")
	}
	for _, row := range []struct {
		name       string
		rate       float64
		fast, slow Duration
		fixed      bool
	}{
		{"S-5", 125e6, 5 * Millisecond, 55 * Millisecond, true},
		{"S-5-auto-carrier", 125e6, 5 * Millisecond, 55 * Millisecond, false},
		{"S-5-auto", 125e6, 5 * Millisecond, 55 * Millisecond, false},
		{"RTT-70-110", 80e6, 35 * Millisecond, 55 * Millisecond, false},
		{"H-3-64KiB", 125e6, 50 * Millisecond, 100 * Millisecond, false},
		{"H-3", 125e6, 50 * Millisecond, 100 * Millisecond, false},
		{"H-7-64KiB", 1250e6, 50 * Millisecond, 50 * Millisecond, false},
		{"H-7", 1250e6, 50 * Millisecond, 50 * Millisecond, false},
		{"H-8", 1250e6, 250 * Microsecond, 250 * Microsecond, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			cfg := cwMPConfigs()
			for i := range cfg {
				c := &cfg[i]
				c.Policy, c.Probation = PolicySpreadETA, -1
				if row.fixed {
					c.Local.InitialMaxData, c.Local.MaxStreamDataBidiRem, c.Local.MaxStreamDataBidiLoc = 32<<20, 32<<20, 32<<20
					c.StreamWindowCap, c.ConnWindowCap = 32<<20, 32<<20
				}
				if err := c.ReserveReceive(); err != nil {
					t.Fatal(err)
				}
			}
			m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, LowWater: true, Backlog: true}, row.fast)
			m.seed([2]uint64{1, 2})
			m.established()
			cold := strings.HasPrefix(row.name, "S-5-auto")
			carrier := row.name == "S-5-auto-carrier"
			ids := []uint64{0}
			if !cold {
				ids = append(ids, m.join())
			}
			var links [2][2]simLink
			for i := range links {
				for j := range links[i] {
					rate := row.rate
					if j == 1 && row.name == "RTT-70-110" {
						rate = 35e6
					}
					links[i][j] = simLink{rate: rate, delay: [2]Duration{row.fast, row.slow}[j]}
				}
			}
			a, b := m.end[0], m.end[1]
			defer a.finishClose()
			defer b.finishClose()
			st, err := a.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			// The ledger counts every edge, including before establishment
			// and while a notification is already pending.
			watch := b.cfg.Budget
			h7 := strings.HasPrefix(row.name, "H-7")
			var dst *Stream
			size := 32 << 20
			if strings.HasSuffix(row.name, "-64KiB") {
				size = 64 << 10
			}
			data := make([]byte, size)
			left := size
			if carrier {
				b.SetPipeCarrierMinRTT(0, 2*row.fast)
			}
			read := make([]byte, 64<<10)
			var got, base, unsent, retained uint64
			batch := GetBatch()
			defer PutBatch(batch)
			warm, measure := 4*Second, 2*Second
			var baseline [2]uint64
			firstSlow := false
			a.workProbe = new(workProbe)
			if cold || row.name == "H-7-64KiB" {
				warm, measure = 3*Second, 17*Second
			}
			const tick = 50 * Microsecond
			for elapsed := Duration(0); elapsed < warm+measure; elapsed += tick {
				m.now = m.now.Add(tick)
				if cold && elapsed == 500*Millisecond {
					ids = append(ids, m.join())
					if carrier {
						b.SetPipeCarrierMinRTT(ids[1], 2*row.slow)
					}
				}
				if elapsed == warm {
					for j := range baseline {
						baseline[j] = links[0][j].bytes
					}
					base = got
				}
				for i, s := range m.end {
					s.SetNow(m.now)
					for j, id := range ids {
						l := &links[i^1][j]
						for len(l.q) > 0 && l.q[0].at <= m.now {
							receiveMessageTest(s, id, 0, l.q[0].data, m.now)
							l.q[0] = simMsg{}
							l.q = l.q[1:]
						}
					}
					if s.NextTimeout() <= m.now {
						s.HandleTimeout(m.now)
					}
					if i == 1 {
						if dst == nil {
							dst, _ = s.TryAccept(true)
						}
						if dst != nil {
							for {
								n, _, err := s.Read(dst, read)
								if err != nil {
									t.Fatal(err)
								}
								got += uint64(n)
								if n == 0 {
									break
								}
							}
						}
					} else {
						for {
							n, err := s.Write(st, data[:left], false)
							if err != nil {
								t.Fatal(err)
							}
							if size != 64<<10 {
								break
							}
							left -= n
							if left != 0 {
								break
							}
							left = size
						}
						s.WaitWrite(st)
						unsent = max(unsent, s.unsent)
					}
					for j, id := range ids {
						l := &links[i][j]
						for {
							before := st.snd.sent
							q := uint64(l.queued(m.now))
							s.SetCarrierUnsent(id, 0, q, m.now)
							if q >= s.NotsentLowat(id, 32<<10) || !s.WantsWrite(id, 0) || !s.PollTransmit(id, 0, batch, DefaultBatch, m.now) {
								break
							}
							if cold && i == 0 && j == 1 && st.snd.sent != before && !firstSlow {
								firstSlow = true
								if dst == nil || dst.rcv.tune == nil || b.conn.tune == nil {
									t.Fatal("no tuning history")
								}
								sr, sh := b.tuneBaseRTT(dst.rcv.tune)
								cr, ch := b.tuneBaseRTT(b.conn.tune)
								minimum, ok := b.pipeMinRTT(b.pipe(id))
								p := a.workProbe
								t.Logf("first slow at %d us, peer min %d us stream/session base %d/%d us windows %d/%d funded %d ECF %.6f/%.6f BLEST %.0f/%d", elapsed/Microsecond, minimum/Microsecond, sr/Microsecond, cr/Microsecond, dst.rcv.window, b.conn.win, b.conn.funded, p.etaSlow, p.etaFast, p.bleNeed, p.bleRoom)
								if carrier && minimum != 2*row.slow {
									t.Errorf("unexpected carrier minimum %d", minimum)
								}
								if !sh || !ch || !ok || sr < minimum || cr < minimum || minimum <= 2*row.fast {
									t.Error("fast arrivals did not activate slow RTT")
								}
							}
							for _, msg := range batch.Messages() {
								l.send(m.now, bytes.Clone(msg))
							}
							s.WriteDone(batch, batch.Len(), nil, m.now)
						}
					}
				}
				if h7 && watch.sequence.Load() != 0 && watch.Pressure() {
					t.Fatalf("pressure at %d us used=%d peak=%d win=%d funded=%d paid=%d", elapsed/Microsecond, watch.Used(), watch.peak, b.conn.win, b.conn.funded, b.conn.buffered-b.conn.held)
				}
				retained = max(retained, a.mp.retained)
			}
			edges := watch.sequence.Load()
			t.Logf("edges=%d peak=%d limit=%d", edges, watch.peak, watch.Limit())
			if h7 && (edges != 0 || watch.Limit() != 1<<30) {
				t.Errorf("H-7 receiver pressure, win=%d funded=%d", b.conn.win, b.conn.funded)
			}
			mbps := float64(got-base) * 8e3 / float64(measure)
			if cold && !firstSlow {
				t.Error("no STREAM dispatch on cold pipe")
			}
			t.Logf("wire Mbit/s %.2f %.2f, ECF rejects %d BLEST rejects %d", float64(links[0][0].bytes-baseline[0])*8e3/float64(measure), float64(links[0][1].bytes-baseline[1])*8e3/float64(measure), a.workProbe.ecfRejected, a.workProbe.blestRejected)
			floor := .95
			if row.name == "S-5" || cold {
				floor = .99
			}
			capacity := row.rate * 16e-6
			if row.name == "RTT-70-110" {
				capacity = (80e6 + 35e6) * 8e-6
			}
			if mbps < capacity*floor || unsent > cfg[0].SendBuffer || unsent == 0 || retained == 0 {
				t.Errorf("send accounting or utilization below target, receive window %d, charge %d, pressure %t", b.conn.win, b.cfg.Budget.Used(), b.underPressure())
			}
			t.Logf("%.2f Mbit/s peak unsent %d retained %d window %d funded %d pressure transitions %d", mbps, unsent, retained, b.conn.win, b.conn.funded, b.cfg.Budget.Snapshot().Sequence)
		})
	}
}
