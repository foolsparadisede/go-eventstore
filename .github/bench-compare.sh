#!/usr/bin/env bash
# Compares the benchmarks of the working tree (head) with a base commit on the
# same machine and fails on a significant regression.
#
#   .github/bench-compare.sh <base-commit>
#
# The head's benchmark_test.go is copied onto the base, so both sides run the
# same benchmarks. Runs alternate between base and head to spread machine
# noise evenly, with their order alternating between rounds. Needs EVENTSTORE_TEST_DATABASE_URL and benchstat on PATH.
#
# Tuning: BENCH_ROUNDS (3), BENCH_COUNT per round (2), BENCH_TIME (1s),
# BENCH_FILTER (.), BENCH_TIME_LIMIT (20), BENCH_MEM_LIMIT (10) in percent.
# EVENTSTORE_BENCH_EVENTS sets the size of the seeded log.
set -euo pipefail

base=${1:?usage: bench-compare.sh <base-commit>}
rounds=${BENCH_ROUNDS:-3}
count=${BENCH_COUNT:-2}
benchtime=${BENCH_TIME:-1s}
filter=${BENCH_FILTER:-.}
head_dir=$(git rev-parse --show-toplevel)
out=$(realpath -m "${BENCH_OUT:-$head_dir/bench-results}")
base_dir=$(mktemp -d)
trap 'git -C "$head_dir" worktree remove --force "$base_dir" >/dev/null 2>&1 || true' EXIT

mkdir -p "$out"
: >"$out/base.txt"
: >"$out/head.txt"

git -C "$head_dir" worktree add --detach "$base_dir" "$base" >/dev/null
cp "$head_dir/benchmark_test.go" "$base_dir/benchmark_test.go"

run() { # dir, output file
  (cd "$1" && go test -run '^$' -bench "$filter" -benchmem -count "$count" -benchtime "$benchtime" .) >>"$2"
}

compare_base=true
if ! (cd "$base_dir" && go test -run '^$' -count 1 . >/dev/null 2>"$out/base-build.log"); then
  echo "::warning::The benchmarks do not build on the base commit; only head results are reported."
  cat "$out/base-build.log"
  compare_base=false
fi

for ((i = 1; i <= rounds; i++)); do
  echo "round $i/$rounds"
  # A benchmark that fails on the base (say, a bug this change fixes) must
  # not hide the head's results; benchstat skips the missing samples.
  # Odd rounds run head first, so neither side always runs on a warmer
  # database.
  if ((i % 2)); then run "$head_dir" "$out/head.txt"; fi
  if $compare_base; then run "$base_dir" "$out/base.txt" || echo "::warning::A benchmark failed on the base commit."; fi
  if ((i % 2 == 0)); then run "$head_dir" "$out/head.txt"; fi
done

summary=${GITHUB_STEP_SUMMARY:-/dev/null}
if ! $compare_base; then
  benchstat "$out/head.txt" | tee "$out/benchstat.txt"
  { echo '## Benchmarks (no base to compare)'; echo '```'; cat "$out/benchstat.txt"; echo '```'; } >>"$summary"
  exit 0
fi

benchstat "base=$out/base.txt" "head=$out/head.txt" | tee "$out/benchstat.txt"
benchstat -format csv "base=$out/base.txt" "head=$out/head.txt" 2>/dev/null >"$out/benchstat.csv"

status=0
(cd "$head_dir" && go run ./.github/benchcheck -time "${BENCH_TIME_LIMIT:-20}" -mem "${BENCH_MEM_LIMIT:-10}") \
  <"$out/benchstat.csv" | tee "$out/verdict.txt" || status=$?
{
  echo "## Benchmarks: base $(git -C "$head_dir" rev-parse --short "$base") vs head"
  echo
  cat "$out/verdict.txt"
  echo
  echo '```'
  cat "$out/benchstat.txt"
  echo '```'
} >>"$summary"
exit $status
