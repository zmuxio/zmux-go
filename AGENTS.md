# AGENTS.md

- Five modules: the root `github.com/zmuxio/zmux-go`, `zmuxquic/`, `zmuxh3/`,
  `zmuxws/` and `seal/`. Use a local workspace for development and
  `GOWORK=off` for release checks; run every check below in each module.
- Before you finish, `gofmt -l .` must print nothing and `go vet ./...` and
  `go test -race ./...` and `golangci-lint run` must pass in every module.
- The root module depends on the standard library and the standard-library-only
  modules already in its `go.mod`; QUIC and HTTP/3 dependencies live in the
  sub-modules.
- Treat everything from peers and the network as untrusted: bound every read
  and every parse, and reject ambiguous framing instead of guessing.
- Methods on nil connection and stream pointers return an error instead of
  panicking.
- User callbacks normally run outside the session lock. A record `Shaper`,
  its factory and its record cursor run under the lock. `BeginRecords` opens
  a cursor, `Sample` proposes a record, and `Finish` commits only the accepted
  prefix. Shaping callbacks must not block or call the session. A panic stops
  shaping on that pipe. The callback restrictions also apply to `HandshakeShaper`.
- Tests must not leak goroutines, sockets or timers, and must not rely on OS
  socket buffer sizes.
- `testdata/spec`, `testdata/pool-shrink` and
  `seal/proto/testdata/vectors` are copied from the specification; do not
  edit them by hand.
- Native fuzz targets (`FuzzXxx`) keep their seeds in the package's
  `testdata/fuzz`; `tools/fuzz.sh [time]` runs them all, and a failing input
  stays there as a regression seed.
- Commit subjects are short, English and imperative.
- Never commit host names, IP addresses or credentials.
