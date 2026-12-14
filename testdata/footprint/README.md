# Idle heap gate

Use a pinned Linux amd64 runner with Go 1.27.5, GOAMD64=v1, the default
Go allocator and four Go processors. The reference machine used a Ryzen 9
9950X3D2 and Linux 6.18.64. Run the root package alone, with no race
detector, profiling, memory limit or concurrent benchmark. In CI, mount
the approved baseline read-only or extract it from the protected base
revision. A candidate must never supply or update its own baseline.

```sh
set -eu
out=$(timeout 5s mktemp -d)
trap 'rm -rf "$out"' EXIT
file=testdata/footprint/linux-amd64-go1.27.5-v2.json
timeout 10s git show "${BASE_SHA:?}:$file" > "$out/anchor.json"
unset GOGC GOMEMLIMIT GODEBUG ZMUX_FOOTPRINT_IDLE ZMUX_FOOTPRINT_PRECISE
unset ZMUX_FOOTPRINT_PROFILE ZMUX_FOOTPRINT_RECORD ZMUX_FOOTPRINT_CALIBRATION
export GOWORK=off GOAMD64=v1 GOMAXPROCS=4 ZMUX_FOOTPRINT=1
export ZMUX_FOOTPRINT_ANCHOR="$out/anchor.json"
timeout -k 5s 180s go test -count=1 -timeout=90s -run '^TestFootprint$' -v .
```

For the first CI deployment, provision the reviewed JSON separately
until the protected branch contains it. Keep the file and logs for each
configuration. Comparison fails on a missing file, changed configuration,
invalid calibration or either limit being exceeded. Never select a later
measurement as the anchor, including a smaller one.

## Measurement and calibration

The JSON records integer batch totals in bytes for both endpoints. The
method `heapalloc-3gc-tcp-pipe-standby-v2` uses the public Go driver with
idle timeout and keep-alive off. Read HeapAlloc after three collections
before and after each population. Release each population before the next.
Warm up 200 in-memory pairs with one stream each and 4,000 goroutine
descriptors. The subsequent in-memory session figure is diagnostic.
Use 1.5 seconds for idle settling except for the joined population.

| Row | Population | Setup | Absolute batch limit | Anchor | Range |
| --- | ---: | --- | ---: | ---: | ---: |
| Session | 200 | Warm up and release 200 loopback TCP pairs | 3481600 | 3381704 | 27056 |
| Stream | 10000 | Warm up and release 10000 streams on one in-memory pair, then repeat on a fresh pair | 15360000 | 14840008 | 18032 |
| Multipath | 200 | Warm up and release 200 pairs, two loopback TCP pipes per pair, second standby, settle 16 seconds with default probes | 9830400 | 9659120 | 44488 |

For each stream, open, write one byte, accept and drain it. Close and wait
for the warm-up pair before creating the measured pair. Sample that pair
empty and again with both handles of each stream still reachable.

The v2 reference uses the production sources at `228936ba` with only
`footprint_test.go` replaced by the v2 harness. Keep the original v1
anchor separate. The ten calibration runs used separate processes of the
same reference binary. The eleventh process supplied the first
post-calibration sample.
The JSON contains all ten samples, the maximum minus minimum per row
(`variation`), the reference revision and the separate anchor (`bytes`).
A batch must fit both the absolute limit and the anchor plus the recorded
range. Without calibration the range is zero.

For a new configuration, fix the method and sample count first. Advance
the method identifier if the driver, carrier, allocator, warm-up or sampling
procedure changes. Run the unchanged reference with
`ZMUX_FOOTPRINT_RECORD=1` and a different unused anchor path for each
calibration process. Assemble the configuration fields, `reference`,
`calibration` (the ten `bytes` maps in order) and `variation` into a
calibration file without a `bytes` field. Freeze this file before taking
the next reference sample. Set `ZMUX_FOOTPRINT_CALIBRATION` to its path
and `ZMUX_FOOTPRINT_ANCHOR` to the new permanent path for that one
recording run. Recording uses an atomic hard link and fails if the path
exists. Keep both recording settings unset for all candidates.
