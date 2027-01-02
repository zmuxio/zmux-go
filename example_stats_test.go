package zmux_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/zmuxio/zmux-go"
)

// Print the state of a session, one line per pipe.
func ExampleConn_Snapshot() {
	show := func(conn *zmux.Conn) {
		var now zmux.ConnSnapshot
		conn.Snapshot(&now)
		fmt.Println(now.Session)
		for _, pipe := range now.Pipes {
			fmt.Println(pipe)
		}
	}
	_ = show
}

// Tell zmux when the system reports a network change.
func ExampleConn_NetworkChanged() {
	// changed receives a value from your platform's network monitor.
	watch := func(conn *zmux.Conn, changed <-chan struct{}) {
		for range changed {
			conn.NetworkChanged()
		}
	}
	_ = watch
}

// Wait for new measurements and read them.
func ExamplePipe_Stats() {
	watch := func(ctx context.Context, conn *zmux.Conn) error {
		for {
			event, err := conn.NextEvent(ctx)
			if err != nil {
				return err
			}
			if event.Kind != zmux.EventPipeQualityChanged {
				continue
			}
			if pipe, ok := conn.Pipe(event.PipeID); ok {
				stats := pipe.Stats()
				if rtt, ok := stats.RTT.Smoothed.Get(); ok {
					fmt.Println("round trip", rtt, "sending", stats.Send.Throughput)
				}
			}
		}
	}
	_ = watch
}

// Tell zmux that the network of one pipe changed.
func ExamplePipe_NetworkChanged() {
	// moved receives the pipes whose network changed.
	watch := func(moved <-chan *zmux.Pipe) {
		for pipe := range moved {
			pipe.NetworkChanged()
		}
	}
	_ = watch
}

// Work out the average speed between two looks.
func ExamplePipeStats() {
	speed := func(before, after zmux.PipeStats) (bytesPerSecond float64, ok bool) {
		seconds := after.At.Sub(before.At).Seconds()
		if seconds <= 0 || after.Generation != before.Generation {
			return 0, false
		}
		return float64(after.Send.BytesSent-before.Send.BytesSent) / seconds, true
	}
	start := time.Now()
	fmt.Println(speed(
		zmux.PipeStats{At: start, Send: zmux.PipeSend{BytesSent: 1000}},
		zmux.PipeStats{At: start.Add(10 * time.Second), Send: zmux.PipeSend{BytesSent: 51_000}}))
	// Output: 5000 true
}

// Find the pipe with the shortest round trip, idle ones included.
func ExamplePipeRTT() {
	nearest := func(ctx context.Context, conn *zmux.Conn) (best *zmux.Pipe) {
		var least time.Duration
		for _, pipe := range conn.Pipes() {
			stats := pipe.Stats()
			if stats.Send.State == zmux.OutboundNone {
				continue // only receives: it has no round trip
			}
			rtt, ok := stats.RTT.Smoothed.Get()
			if !ok {
				// Measure it now. Data goes on meanwhile.
				var err error
				if rtt, err = pipe.Ping(ctx); err != nil {
					log.Printf("pipe %d: %v", pipe.ID(), err)
					continue
				}
			}
			if best == nil || rtt < least {
				best, least = pipe, rtt
			}
		}
		return best
	}
	_ = nearest
}

// Work out the packet loss between two looks at the same connection.
func ExampleCarrierSample() {
	lossBetween := func(before, after zmux.CarrierSample) (rate float64, ok bool) {
		first, ok := before.Counters.Get()
		last, known := after.Counters.Get()
		if !ok || !known || before.CarrierID != after.CarrierID || before.Restarts != after.Restarts {
			return 0, false // counting began anew: go on from after
		}
		sent := last.Sent - first.Sent
		if sent == 0 {
			return 0, false
		}
		// QUIC takes back a loss when the packet arrives after all.
		return float64(max(last.Lost, first.Lost)-first.Lost) / float64(sent), true
	}
	_ = lossBetween
}

// Follow how well the session is covered.
func ExampleMembership_Changed() {
	follow := func(conn *zmux.Conn) {
		var now zmux.ConnSnapshot
		for {
			changed := conn.Membership().Changed()
			conn.Snapshot(&now)
			if missing := now.Capacity.Required &^ now.Capacity.Covered; missing != 0 {
				fmt.Println("no pipe for", missing)
			}
			select {
			case <-changed:
			case <-conn.Done():
				return
			}
		}
	}
	_ = follow
}

// A reading without a current value is not a zero.
func ExampleReading() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, server, err := sessions(ctx, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer closeBoth(client, server)
	pipe, _ := client.Pipe(0)
	stats := pipe.Stats()
	if _, ok := stats.Send.Capacity.Get(); !ok {
		fmt.Println("capacity:", stats.Send.Capacity)
	}
	// Output: capacity: -
}
