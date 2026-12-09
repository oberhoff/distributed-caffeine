#!/usr/bin/env bash
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
#
# Loops tests under conditions close to the nightly's, to bring out races seen only on GitHub's runners (VISION.md,
# "Open work", Robustness): the nightly's JDK (17), the test JVM told it has a runner's CPUs (4), and the host's other
# cores kept busy, so that the JVM and the containers contend for CPU as on a loaded runner. Runs in a copy of the
# working tree, so that editing the repository meanwhile changes nothing in the loop. Each failure is kept with its
# report (target/test-failures) and the run's log.
#
# Usage: ci-like-loop.sh [options] 'Class$Topology|test name' ...
#   -j DIR    the JDK to run with (default: $JAVA_17_HOME, else SDKMAN's newest 17)
#   -t HOURS  how long (default 5); stop earlier by creating the file STOP in the output directory
#   -c CPUS   the CPUs the test JVM is told it has (default 4, a GitHub runner's)
#   -b N      busy loops on the host (default: its cores minus the CPUs above)
#   -o DIR    output (default: <temp dir>/distributed-caffeine-ci-like); the copy, the log, failures in runs/
# Each target is a Surefire class pattern and a -Dtests.only filter, e.g.
#   'PostgresIntegrationTest$Postgres_12_latest__Single_Server|the_store_stays_fresh_and_every_instance_converges_on_it'
set -u
shopt -s nullglob

root=$(cd "$(dirname "$0")/../../.." && pwd)
usage() { awk 'NR > 2 && /^#/ { sub(/^# ?/, ""); print; next } NR > 2 { exit }' "$0"; }
jdk=${JAVA_17_HOME:-}
if [[ -z $jdk ]]; then
  candidates=("$HOME"/.sdkman/candidates/java/17.*)
  (( ${#candidates[@]} )) && jdk=${candidates[${#candidates[@]}-1]}
fi
temp=${TMPDIR:-/tmp}
hours=5 cpus=4 burners= out=${temp%/}/distributed-caffeine-ci-like
while getopts j:t:c:b:o: option; do
  case $option in
    j) jdk=$OPTARG ;; t) hours=$OPTARG ;; c) cpus=$OPTARG ;; b) burners=$OPTARG ;; o) out=$OPTARG ;;
    *) usage; exit 2 ;;
  esac
done
shift $((OPTIND - 1))
(( $# )) || { usage; exit 2; }
[[ -x $jdk/bin/java ]] || { echo "no JDK at '$jdk' (-j, or JAVA_17_HOME)"; exit 1; }
cores=$(getconf _NPROCESSORS_ONLN)
burners=${burners:-$(( cores > cpus ? cores - cpus : 0 ))}

tree=$out/tree
rm -rf "$tree" "$out/STOP"
mkdir -p "$tree" "$out/runs"
rsync -a --exclude target "$root/" "$tree/"
cd "$tree" || exit 1
export JAVA_HOME=$jdk PATH=$jdk/bin:$PATH
echo "$(date +%H:%M) $(java -version 2>&1 | head -1), JVM told $cpus CPUs, $burners busy loops, until $hours h, in $out"
mvn -B -q -DskipErrorProne -Djacoco.skip=true test-compile > "$out/compile.log" 2>&1 \
  || { echo "compile failed, see $out/compile.log"; exit 1; }

round=0 ok=0 failed=0 broken=0 reason="time up"
for ((i = 0; i < burners; i++)); do (while :; do :; done) & done
# the closing line on every way out; a trapped signal ends the script (a handler alone would let the loop run on), and
# an untrapped one, such as the hangup of a closed session, would end it without running the EXIT trap; the children
# killed are the busy loops and a test run in progress (Testcontainers removes its containers once the JVM is gone)
trap 'pkill -P $$ 2>/dev/null
      echo "$(date +%H:%M) done after $round rounds ($reason): $ok ok, $failed failed, $broken broken"' EXIT
trap 'reason="stopped by a signal"; exit 130' HUP INT TERM

end=$(( $(date +%s) + hours * 3600 ))
while (( $(date +%s) < end )) && [[ ! -e $out/STOP ]]; do
  round=$((round + 1))
  for target in "$@"; do
    test=${target%%|*} only=${target#*|}
    name=${test#*\$}
    rm -rf target/test-failures
    start=$(date +%s)
    mvn -B -DskipErrorProne -Djacoco.skip=true test "-Dtest=$test" "-Dtests.only=$only" \
        "-DargLine=-XX:ActiveProcessorCount=$cpus" > "$out/runs/last.log" 2>&1
    took=$(( $(date +%s) - start ))
    # the run's total (Surefire's last summary line): 0 means the filter selected nothing, which is no pass
    tests=$(grep -E '^\[(INFO|WARNING|ERROR)\] Tests run:' "$out/runs/last.log" | tail -1 \
        | sed -E 's/.*Tests run: ([0-9]+).*/\1/')
    failures=(target/test-failures/*.txt)
    if (( ${#failures[@]} )); then
      mkdir -p "$out/runs/fail-$round-$name"
      cp "${failures[@]}" "$out/runs/last.log" "$out/runs/fail-$round-$name/"
      failed=$((failed + 1))
      echo "$(date +%H:%M) round $round $name FAILED (${took} s)"
    elif ! grep -q "BUILD SUCCESS" "$out/runs/last.log" || [[ ${tests:-0} == 0 ]]; then
      mkdir -p "$out/runs/broken-$round-$name"
      cp "$out/runs/last.log" "$out/runs/broken-$round-$name/"
      broken=$((broken + 1))
      echo "$(date +%H:%M) round $round $name BROKEN: ${tests:-0} tests, no failure recorded (${took} s)"
    else
      ok=$((ok + 1))
      echo "$(date +%H:%M) round $round $name ok, $tests tests (${took} s)"
    fi
  done
done
[[ -e $out/STOP ]] && reason="STOP file"
