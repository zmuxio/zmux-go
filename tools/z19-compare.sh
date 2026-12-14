#!/usr/bin/env bash
# Run on a quiet Linux host with benchstat on PATH. No checkout or reset.
# timeout 20m bash tools/z19-compare.sh
# --build-only compiles both sides and runs no measurements.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
out=$(timeout 5s mktemp -d "${TMPDIR:-/tmp}/z19.XXXXXXXX")
echo "Output in $out"
tree=cb4a288a223003bdd91f5994645a23b1c0147905
timeout 5s mkdir "$out/baseline"
timeout 35s git archive "$tree" | timeout 35s tar -xC "$out/baseline"
timeout 5s cp bench_test.go "$out/baseline/"
timeout 5s cp internal/core/dgram_bench_test.go "$out/baseline/internal/core/"
# The old auto buffer intentionally violates the new 4 MiB assertion.
timeout 5s sed 's/unsent > cfg\[0\].SendBuffer || //' internal/core/send_sim_test.go >"$out/baseline/internal/core/send_sim_test.go"
export GOWORK=off
unset GOMEMLIMIT GODEBUG
timeout 10s go version > "$out/go-version"
for version in before after; do
    dir=$root
    if [[ $version == before ]]; then dir=$out/baseline; fi
    (
        cd "$dir"
        timeout 150s go test -c -o "$out/$version.root" .
        timeout 150s go test -c -o "$out/$version.core" ./internal/core
    )
done
if [[ ${1:-} == --build-only ]]; then exit 0; fi
command -v benchstat >/dev/null
printf 'time_utc\tload1\tversion\tcase\n' >"$out/load.tsv"
record() {
    local one rest
    read -r one rest </proc/loadavg
    TZ=UTC printf '%(%FT%TZ)T\t%s\t%s\t%s\n' -1 "$one" "$version" "$1" >>"$out/load.tsv"
}
rr='^BenchmarkMultipathSpread$/^round-robin$'
dg='^BenchmarkDatagram(Native|Receive)$'
run_bench() {
    local name=$1 package=$2 pattern=$3 iterations=$4
    record "$name"
    timeout 45s "$out/$version.$package" -test.run '^$' -test.bench "$pattern" \
        -test.benchtime="${iterations}x" -test.benchmem >>"$out/$version.$name"
}
for round in {1..4}; do
    for version in before after after before; do
        run_bench default root "$rr" 10000
        GOMEMLIMIT=50MiB run_bench limited root "$rr" 10000
        for path in short long; do
            run_bench "$path" root "^BenchmarkMultipathHeterogeneousBulk$/^${path}$" 1024
        done
        run_bench datagram core "$dg" 30000
    done
done
for name in default limited short long datagram; do
    echo "$name"
    timeout 20s benchstat "$out"/{before,after}."$name" | timeout 20s tee "$out/$name.stats"
done
# Run profiles separately so their overhead stays out of the comparisons.
profile_cpu() {
    local name=$1 package=$2 pattern=$3 iterations=$4
    local prefix="$out/$version.$name"
    record "cpu-$name"
    timeout 60s "$out/$version.$package" -test.run '^$' -test.bench "$pattern" \
        -test.benchtime="${iterations}x" -test.cpuprofile="$prefix.cpu" >"$prefix.cpu.log"
    timeout 30s go tool pprof -top "$out/$version.$package" "$prefix.cpu" >"$prefix.cpu.top"
}
for version in before after; do
    profile_cpu default root "$rr" 10000
    GOMEMLIMIT=50MiB profile_cpu limited root "$rr" 10000
    profile_cpu datagram core "$dg" 100000
    for name in default limited; do
        prefix="$out/$version.$name"
        record "trace-$name"
        (
            if [[ $name == limited ]]; then export GOMEMLIMIT=50MiB; fi
            GODEBUG=gctrace=1 timeout 60s "$out/$version.root" -test.run '^$' \
                -test.bench "$rr" -test.benchtime=10000x -test.trace="$prefix.trace" \
                >"$prefix.profile" 2>"$prefix.gc"
        )
        timeout 60s go tool trace -d=parsed "$prefix.trace" |
            timeout 60s awk '/RangeBegin.*GC concurrent mark phase/{n++} /RangeBegin.*GC mark assist/{m++}
                END{print "phases",n+0,"assists",m+0}' >>"$prefix.profile"
    done
    record allocs
    timeout 60s "$out/$version.core" -test.run '^$' -test.bench "$dg" -test.benchtime=50000x \
        -test.memprofile="$out/$version.allocs" -test.memprofilerate=1024 >"$out/$version.profile"
    timeout 30s go tool pprof -top -alloc_space "$out/$version.core" "$out/$version.allocs" >"$out/$version.top"
    for row in S-5 S-5-auto H-3 H-7 H-8; do
        record "$row"
        (cd internal/core && ZMUX_SEND_SIM=1 timeout 180s "$out/$version.core" \
            -test.run "^TestSendAccounting$/^${row}$" -test.v) >>"$out/$version.sim"
    done
done
echo "Results and load.tsv in $out"
