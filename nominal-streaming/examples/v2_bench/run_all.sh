#!/usr/bin/env bash
# Runs the five experiments of the v2 WriteStream readout on this branch, in order, with the
# readout's configurations, and stops at the first run that fails.
#
#   NOMINAL_API_URL=... NOMINAL_DATASET_RID=... NOMINAL_TOKEN=... \
#     nominal-streaming/examples/v2_bench/run_all.sh <output-dir> [label]
#
# <output-dir> must be new or empty. It gets one CSV per experiment (all with the same columns,
# so they can be concatenated), a log per run under logs/, and commands.txt with every command
# line that ran. [label] goes in every CSV row; it defaults to the current branch.
#
# The token is read from the environment by the harness itself. It is never put on a command
# line, echoed or written to a file here, and the harness never prints it.
#
# Optional environment:
#   V2_BENCH_OFFLINE_ONLY=1     run experiments 1 and 2 only (no server, no credentials)
#   V2_BENCH_MAX_RUN_SECS=n     --max-run-secs for every live run (default 120)
#   V2_BENCH_PER_STREAM_PASS=1  after experiment 5, run it again with --buffer-mode per-stream,
#                               the write buffering closest to the reference's (see sweep.rs)
#
# A run fails when the harness exits with a status other than 0: 1 a run could not start, 2 bad
# arguments or environment, 3 a live run was INCOMPLETE at --max-run-secs, 4 a sweep stopped at a
# step with a rejection or an error.

set -euo pipefail

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    echo "usage: $0 <output-dir> [label]" >&2
    exit 2
fi
out="$1"
here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../../.." && pwd)"
label="${2:-$(cd "$repo" && git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unlabelled)}"
offline_only="${V2_BENCH_OFFLINE_ONLY:-0}"
max_run_secs="${V2_BENCH_MAX_RUN_SECS:-120}"

if [ "$offline_only" != "1" ]; then
    # Only the names are ever printed.
    for name in NOMINAL_API_URL NOMINAL_DATASET_RID NOMINAL_TOKEN; do
        if [ -z "${!name:-}" ]; then
            echo "error: $name is not set (set V2_BENCH_OFFLINE_ONLY=1 for experiments 1 and 2 only)" >&2
            exit 2
        fi
    done
fi

if [ -e "$out" ] && [ -n "$(ls -A "$out" 2>/dev/null)" ]; then
    echo "error: $out is not empty; give a new directory so runs are not mixed" >&2
    exit 2
fi
mkdir -p "$out/logs"
out="$(cd "$out" && pwd)"

cd "$repo"
echo "building the dev and release harness"
cargo build -p nominal-streaming --example v2_bench --locked
cargo build --release -p nominal-streaming --example v2_bench --locked
target="${CARGO_TARGET_DIR:-$repo/target}"
dev="$target/debug/examples/v2_bench"
release="$target/release/examples/v2_bench"

{
    echo "label: $label"
    echo "commit: $(git rev-parse HEAD 2>/dev/null || echo unknown)"
    echo "started: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo
} >"$out/commands.txt"

# run <log name> <build> <csv name> <harness arguments...>
run() {
    local name="$1" build="$2" csv="$3"
    shift 3
    local binary="$dev"
    if [ "$build" = "release" ]; then
        binary="$release"
    fi
    local log="$out/logs/$name.log"
    echo
    echo "=== $name ($build build): v2_bench $*"
    echo "$name ($build build): v2_bench $* --csv $csv --label $label" >>"$out/commands.txt"
    local status=0
    "$binary" "$@" --csv "$out/$csv" --label "$label" 2>&1 | tee "$log" || status="${PIPESTATUS[0]}"
    if [ "$status" -ne 0 ]; then
        echo "FAILED: $name exited with status $status; see $log" >&2
        echo "FAILED: $name exited with status $status" >>"$out/commands.txt"
        exit "$status"
    fi
}

# Experiment 1: offline wire size, 12 profiles, 50,000 points, seed 42. K=4 is what the live
# suite runs; K=1 puts every flush in one chunk, as the reference's hand-built chunk is.
run 1a_offline_k4 release exp1_offline.csv --profile all --points 50000 --seed 42 --pool-size 4
run 1b_offline_k1 release exp1_offline.csv --profile all --points 50000 --seed 42 --pool-size 1

# Experiment 2: offline, 200 series with 10 tags each.
run 2a_tag_sweep_k1 release exp2_tag_sweep.csv --tag-sweep --seed 42 --pool-size 1
run 2b_tag_sweep_k4 release exp2_tag_sweep.csv --tag-sweep --seed 42 --pool-size 4

if [ "$offline_only" = "1" ]; then
    echo
    echo "V2_BENCH_OFFLINE_ONLY=1: experiments 3, 4 and 5 were not run. Output is in $out"
    exit 0
fi

live=(--max-run-secs "$max_run_secs")

# Experiment 3: live functional suite. A dev build, K=4, W=4, S=4 MiB, 50,000 points.
for compression in none gzip zstd; do
    run "3_live_v2_$compression" dev exp3_live.csv --live --transport v2-grpc \
        --compression "$compression" --profile all --points 50000 --seed 42 \
        --pool-size 4 --window 4 --chunk-bytes 4194304 "${live[@]}"
done
run 3_live_v1_http dev exp3_live.csv --live --transport v1-http --profile all --points 50000 \
    --seed 42 "${live[@]}"

# Experiment 4: live pool sweep. A dev build, 1 producer, 64 untagged noisy channels, 5,000
# points an enqueue, max_request_delay 50 ms, 128 MiB, 5 s of producing, the drain in the rate.
# `pool` and `zstd` are the reference's own step lists.
run 4a_sweep_pool dev exp4_sweep.csv --sweep pool --channels 64 --seed 42 "${live[@]}"
run 4b_sweep_zstd dev exp4_sweep.csv --sweep zstd --channels 64 --seed 42 "${live[@]}"
# The cells of the readout's table that neither list has: K, S, codec.
for cell in "1 4194304 gzip" "2 4194304 gzip" "16 4194304 gzip" "4 1048576 gzip" \
    "4 16777216 gzip" "4 16777216 zstd"; do
    read -r k s codec <<<"$cell"
    run "4c_sweep_custom_k${k}_s${s}_${codec}" dev exp4_sweep.csv --sweep custom --channels 64 \
        --seed 42 --pool-size "$k" --window 4 --chunk-bytes "$s" --compression "$codec" \
        "${live[@]}"
done

# Experiment 5: live steady state. A release build, K=16, zstd, 64 channels, 5,000 points an
# enqueue, max_request_delay 100 ms, 256 MiB, 2 s of warm-up and a 5 s window without the drain;
# 4 producers at 6M, 10M, 15M and 20M points/s and uncapped, then 1 producer uncapped.
run 5_sweep_steady release exp5_steady.csv --sweep steady --channels 64 --seed 42 "${live[@]}"

if [ "${V2_BENCH_PER_STREAM_PASS:-0}" = "1" ]; then
    run 5b_sweep_steady_per_stream_buffer release exp5_steady_per_stream_buffer.csv \
        --sweep steady --channels 64 --seed 42 --buffer-mode per-stream "${live[@]}"
fi

echo
echo "all five experiments finished. Output is in $out"
