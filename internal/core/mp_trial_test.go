package core

import (
	"slices"
	"testing"
)

// Trials of an equal pipe hold up the urgent data that uses both pipes, yet
// without them a direction would stay on a pipe much slower than the other.
func TestTrialsBesideUrgentData(t *testing.T) {
	skipUnderRace(t)
	const ms, mbit = Millisecond, 1e6 / 8
	for _, c := range []struct {
		name  string
		rates [2]float64 // the bulk direction starts on the second pipe
		echo  Duration   // the most that 95 % of the echoes may take, 0: any
		moves int        // at most
		rate  float64    // the least for the bulk direction
	}{
		{"equal", [2]float64{100, 100}, 23 * ms, 10, 95},
		{"slower", [2]float64{100, 20}, 0, 10, 90},
	} {
		t.Run(c.name, func(t *testing.T) {
			x := newSlowSim(t, 10*ms, PolicyAffinity, steadyRate(c.rates[0]*mbit), steadyRate(c.rates[1]*mbit))
			s, r := x.end[0], x.end[1]
			s.cfg.Redundancy, r.cfg.Redundancy = true, true
			x.reader.m = nil
			echo, err := s.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			s.SetPriority(echo, 0, false)
			const took = 35 * Second
			data, buf := make([]byte, 1<<20), make([]byte, 64<<10)
			var sent []Time
			var echoes []Duration
			var peers []*Stream
			bulk := 0
			x.write = func() {
				if x.now >= x.wake {
					if n, err := s.Write(echo, data[:32], false); err != nil || n != 32 {
						t.Fatal(n, err)
					}
					sent = append(sent, x.now)
					x.wake = x.now.Add(50 * ms)
				}
				for n := 1; n != 0; {
					if n, err = s.Write(x.stream, data, false); err != nil {
						t.Fatal(err)
					}
				}
				s.WaitWrite(x.stream)
				for st, _ := r.TryAccept(true); st != nil; st, _ = r.TryAccept(true) {
					peers = append(peers, st)
				}
				for _, st := range peers {
					for n := 1; n != 0; {
						if n, _, err = r.Read(st, buf); err != nil {
							t.Fatal(err)
						}
						if st.id != echo.id {
							bulk += n
							continue
						}
						r.SetPriority(st, 0, false)
						if _, err := r.Write(st, buf[:n], false); err != nil {
							t.Fatal(err)
						}
					}
				}
				n, _, err := s.Read(echo, buf)
				if err != nil {
					t.Fatal(err)
				}
				for ; n >= 32; n -= 32 {
					echoes = append(echoes, x.now.Sub(sent[len(echoes)]))
				}
			}
			moves, last := 0, (*Pipe)(nil)
			x.placed = func() {
				if p := s.boundPipe(x.stream); p != last {
					moves, last = moves+1, p
				}
			}
			x.until(took, func() bool { return false })
			if len(echoes) < 600 {
				t.Fatalf("%d echoes", len(echoes))
			}
			slices.Sort(echoes)
			late, rate := echoes[len(echoes)*95/100], float64(bulk)/(float64(took)/1e9)/mbit
			t.Logf("95 %% of the echoes within %.1f ms, %d moves, %.1f Mbit/s", float64(late)/1e6, moves, rate)
			if c.echo != 0 && late > c.echo || moves > c.moves || rate < c.rate {
				t.Errorf("want at most %d ms, %d moves, at least %.0f Mbit/s", c.echo/ms, c.moves, c.rate)
			}
		})
	}
}
