package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/testpeer"
)

// The native interop servers use other transports. Serve one TCP
// stream from the test binary, using the normal session driver.
func TestCutProcessEcho(t *testing.T) {
	if os.Getenv("ZMUX_CUT_ECHO") != "1" {
		return
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	if _, err := fmt.Fprintln(os.Stdout, "LISTEN", ln.Addr()); err != nil {
		t.Fatal(err)
	}
	raw, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	server, err := Start(t.Context(), NetPipe(raw), RoleServer, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Abort(0, "")
	stream, err := server.AcceptBi(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(stream, stream)
}

func TestCutProcess(t *testing.T) {
	for _, signal := range []syscall.Signal{syscall.SIGKILL, syscall.SIGSTOP} {
		t.Run("Go/echo/step1/both/"+signal.String(), func(t *testing.T) {
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCutProcessEcho$", "-test.timeout=25s")
			cmd.Env = append(os.Environ(), "ZMUX_CUT_ECHO=1")
			cmd.Stderr = os.Stderr
			child := testpeer.Start(t, cmd, false)
			var dial net.Dialer
			raw, err := dial.DialContext(ctx, "tcp", child.Expect(t, "LISTEN "))
			if err != nil {
				t.Fatal(err)
			}
			client, err := Start(ctx, NetPipe(raw), RoleClient, &Config{Timeouts: Timeouts{MaxIdleTimeout: time.Second}, Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: -1}}})
			if err != nil {
				t.Fatal(err)
			}
			defer client.Abort(0, "")
			st, err := client.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = st.Write([]byte("live")); err != nil {
				t.Fatal(err)
			}
			var data [4]byte
			if _, err = io.ReadFull(st, data[:]); err != nil || string(data[:]) != "live" {
				t.Fatalf("echo %q %v", data, err)
			}
			if err = cmd.Process.Signal(signal); err != nil {
				t.Fatal(err)
			}
			calls := make(chan error, 2)
			go func() { _, e := st.Read(data[:]); calls <- e }()
			go func() { _, e := client.AcceptUni(ctx); calls <- e }()
			select {
			case <-client.Done():
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			for _, e := range []error{client.Wait(), <-calls, <-calls} {
				if signal == syscall.SIGKILL {
					if _, ok := errors.AsType[*PipesLostError](e); !ok {
						t.Fatalf("want pipes lost: %v", e)
					}
				} else if idle, ok := errors.AsType[*IdleTimeoutError](e); !ok || idle.Remote {
					t.Fatalf("want local idle: %v", e)
				}
			}
			stats := client.Stats()
			if stats.Streams.Active|stats.Send.BytesUnsent|stats.Receive.BytesUnread|stats.Send.BytesRetained != 0 {
				t.Fatal("session still holds streams or bytes")
			}
		})
	}
}
