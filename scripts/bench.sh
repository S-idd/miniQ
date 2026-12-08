#!/bin/sh
# MiniQ benchmark runner. POSIX sh; uses only tools present on macOS and Linux.
#
#   scripts/bench.sh quick            ~20 s smoke check (one short run of each scenario)
#   scripts/bench.sh full             the Day 23 parameter matrix (long)
#   scripts/bench.sh full --dry-run   print the matrix commands without running them
#   scripts/bench.sh headline         the Day 23 headline matrix: exactly the invocations in scripts/headline-matrix.txt
#   scripts/bench.sh headline --dry-run   print them without running (a real headline run refuses a dirty git tree)
#
# Requires Maven running on Java 21. If your default JDK is not 21, set JAVA_HOME for this command:
#   JAVA_HOME=/path/to/jdk-21 scripts/bench.sh quick
# Summarize results: java -cp miniq-benchmark/target/miniq-benchmark.jar dev.miniq.benchmark.ResultsSummarizer --summarize bench-results/results.jsonl
# Results: bench-results/results.jsonl (one JSON line per run), server logs in bench-results/logs/.
# Refuses to start while a miniq-server.jar process is running. SIGINT and SIGTERM are passed on to the harness.
set -eu

MODE=${1:-}
DRY_RUN=no
if [ "${2:-}" = "--dry-run" ]; then DRY_RUN=yes; fi
case "$MODE" in
  quick|full|headline) ;;
  *) echo "usage: $0 quick | full | headline [--dry-run]" >&2; exit 2 ;;
esac

ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
OUT=${BENCH_OUT:-bench-results}

if [ -n "${JAVA_HOME:-}" ]; then JAVA="$JAVA_HOME/bin/java"; else JAVA=java; fi

mvn_java=$(mvn -version 2>/dev/null | sed -n 's/^Java version: \([0-9][0-9]*\).*/\1/p')
if [ "$mvn_java" != "21" ]; then
  echo "refusing to run: mvn uses Java '${mvn_java:-unknown}', need 21 (set JAVA_HOME to a JDK 21 for this command)" >&2
  exit 1
fi
java_spec=$("$JAVA" -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java\.specification\.version = //p')
if [ "$java_spec" != "21" ]; then
  echo "refusing to run: $JAVA is Java '${java_spec:-unknown}', need 21" >&2
  exit 1
fi

# A server left behind (for example after SIGKILL of the harness) would distort the measurements.
if [ "$DRY_RUN" = no ]; then
  running=$(ps -A -ww -o pid= -o args= | awk '$2 ~ /(^|\/)java$/ && index($0, "miniq-server.jar") { printf "%s%s", sep, $1; sep = " " }')
  if [ -n "$running" ]; then
    echo "refusing to run: miniq-server.jar is already running, pid(s): $running" >&2
    echo "stop it with: kill $running" >&2
    exit 1
  fi
fi

echo "== environment =="
echo "uname:  $(uname -srm)"
case "$(uname -s)" in
  Darwin)
    echo "cpu:    $(sysctl -n machdep.cpu.brand_string 2>/dev/null || echo unknown)"
    echo "cores:  $(sysctl -n hw.ncpu 2>/dev/null || echo unknown)"
    echo "ram:    $(sysctl -n hw.memsize 2>/dev/null || echo unknown) bytes" ;;
  Linux)
    echo "cpu:    $(sed -n 's/^model name[[:space:]]*: //p' /proc/cpuinfo | head -n 1)"
    echo "cores:  $(getconf _NPROCESSORS_ONLN 2>/dev/null || echo unknown)"
    echo "ram:    $(sed -n 's/^MemTotal:[[:space:]]*//p' /proc/meminfo)" ;;
  *) echo "cpu:    unknown" ;;
esac
echo "java:   $("$JAVA" -version 2>&1 | head -n 1)"
echo "maven:  $(mvn -version 2>/dev/null | head -n 1)"

COMMIT=$(git rev-parse HEAD 2>/dev/null || echo unknown)
if [ -n "$(git status --porcelain 2>/dev/null)" ]; then COMMIT="$COMMIT-dirty"; fi
echo "commit: $COMMIT"
echo "output: $OUT"

# A headline run records the commit hash with every result; it must name a clean tree.
if [ "$MODE" = headline ] && [ "$DRY_RUN" = no ]; then
  case "$COMMIT" in
    *-dirty) echo "refusing to run: the git tree has uncommitted changes ($COMMIT); commit or stash them first" >&2; exit 1 ;;
    unknown) echo "refusing to run: cannot determine the git commit" >&2; exit 1 ;;
  esac
fi

if [ "$DRY_RUN" = no ]; then
  echo "== build =="
  mvn -q -pl miniq-server,miniq-benchmark -am -DskipTests package
fi
BENCH_JAR=miniq-benchmark/target/miniq-benchmark.jar
SERVER_JAR=miniq-server/target/miniq-server.jar

# The harness runs as a background child so that this script can react to signals while it waits.
alive() {
  case "$(ps -o stat= -p "$1" 2>/dev/null)" in ''|*Z*) return 1 ;; esac
}
# $1 = exit status. The harness always gets TERM: a background child of a non-interactive shell starts
# with SIGINT ignored, so forwarding INT would do nothing.
stop_harness() {
  trap '' INT TERM
  set +u; pid=$!; set -u
  if [ -n "$pid" ] && alive "$pid"; then
    echo "signal received: stopping harness pid $pid" >&2
    kill -TERM "$pid" 2>/dev/null || true
    tries=0
    while alive "$pid" && [ "$tries" -lt 30 ]; do sleep 1; tries=$((tries + 1)); done
    if alive "$pid"; then
      echo "harness did not exit within 30 s: killing it; check for a leftover miniq-server.jar process" >&2
      kill -KILL "$pid" 2>/dev/null || true
    fi
    wait "$pid" 2>/dev/null || true
  fi
  exit "$1"
}
trap 'stop_harness 130' INT
trap 'stop_harness 143' TERM

FAILED=0
bench() {
  echo "+ $JAVA -jar $BENCH_JAR $* --server-jar $SERVER_JAR --out $OUT --git-commit $COMMIT"
  if [ "$DRY_RUN" = yes ]; then return 0; fi
  "$JAVA" -jar "$BENCH_JAR" "$@" --server-jar "$SERVER_JAR" --out "$OUT" --git-commit "$COMMIT" &
  wait $! || FAILED=1
}

if [ "$MODE" = quick ]; then
  echo "== quick (smoke, not a result) =="
  bench --scenario publish --connections 1 --payload-bytes 1024 --warmup-ms 2000 --measure-ms 5000 --server-mode memory
  bench --scenario latency --rate 1000 --payload-bytes 1024 --warmup-ms 2000 --measure-ms 5000 --server-mode memory
elif [ "$MODE" = headline ]; then
  MATRIX=scripts/headline-matrix.txt
  if [ ! -f "$MATRIX" ]; then echo "missing $MATRIX" >&2; exit 1; fi
  echo "== headline matrix ($MATRIX) =="
  echo "started: $(date '+%Y-%m-%d %H:%M:%S')"
  COUNT=0
  # fd 3 keeps the harness (a background child) away from the matrix file
  while IFS= read -r line <&3 || [ -n "$line" ]; do
    case "$line" in ''|'#'*) continue ;; esac
    COUNT=$((COUNT + 1))
    # intentionally unquoted: one line is one list of harness arguments (none contains spaces or glob characters)
    bench $line
  done 3< "$MATRIX"
  echo "$COUNT invocations; finished: $(date '+%Y-%m-%d %H:%M:%S')"
else
  echo "== full matrix =="
  RUNS=5; WARMUP=10000; MEASURE=30000
  for mode in memory NONE EVERY_WRITE; do
    for size in 128 1024 8192; do
      for conns in 1 4; do
        bench --scenario publish --connections $conns --payload-bytes $size --server-mode $mode \
          --warmup-ms $WARMUP --measure-ms $MEASURE --runs $RUNS
      done
      for rate in 1000 5000; do
        bench --scenario latency --rate $rate --payload-bytes $size --server-mode $mode \
          --warmup-ms $WARMUP --measure-ms $MEASURE --runs $RUNS
      done
    done
  done
fi

if [ "$FAILED" -ne 0 ]; then
  echo "one or more benchmark invocations reported INVALID runs (see above)" >&2
  exit 1
fi
