package zmux_test

import (
	"io"
	"runtime"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/helpers"
)

func TestSpliceReleasedStreamsSkipOrphans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, in := zmux.RelayPair(t, zmux.RelayConfig)
		out, server := zmux.RelayPair(t, zmux.RelayConfig)
		cs, source := zmux.OpenRelayStream(t, client, in)
		target, err := out.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		relay, err := helpers.StartSplice(t.Context(), source, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer relay.Abort(0)
		ss, err := server.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		// Only the relay owns source and target while forwarding.
		synctest.Wait()
		runtime.GC()
		var data [1]byte
		if _, err := io.ReadFull(ss, data[:]); err != nil || data[0] != 97 {
			t.Fatal(err)
		}
		_ = cs.Close()
		_ = ss.Close()
		if _, err := io.ReadAll(ss); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(cs); err != nil {
			t.Fatal(err)
		}
		result, err := relay.Wait(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if result.AtoB.End.Kind != helpers.SpliceFinished || result.BtoA.End.Kind != helpers.SpliceFinished {
			t.Fatalf("splice ended early: %+v", result)
		}
		synctest.Wait()
		zmux.CheckRelayHandles(t, in, out)
	})
}
