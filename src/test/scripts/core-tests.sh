#!/bin/bash
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
#
# The core's tests (all but the integration tests) in four groups at a time, each in a copy of the tree of its own: as
# long as the longest group takes (about 15 min, the property test) instead of 40 min in one run. The last group, with
# every class no other names, runs alone after them, as some of its tests wait for real time and a busy machine
# disturbs them. Together they run every class of a single run, counted at the end.
#
# Usage: src/test/scripts/core-tests.sh [directory for the copies] [further arguments of Maven]
set -u
cd "$(dirname "$0")/../../.." || exit 1
tree=$PWD
copies=${1:-$(mktemp -d)}
[ $# -gt 0 ] && shift
others='!%regex[.*(IntegrationTest|jmh_generated|InternalPropertyTest|InternalPathParityTest|CaffeineParityTest|InternalExplorationTest|InternalOverlapTest|InternalReentranceTest|InternalEnduranceTest).*]'

run() { # name, tests, arguments
  local name=$1 tests=$2 started=$SECONDS result=passed
  shift 2
  mkdir -p "$copies/$name"
  rsync -a --delete --exclude .git --exclude target "$tree/" "$copies/$name/"
  rm -rf "$copies/$name/target/surefire-reports" "$copies/$name/target/test-failures"
  (cd "$copies/$name" && mvn -B -q -DskipErrorProne test "-Dtest=$tests" "$@" > "$copies/$name.log" 2>&1) || result=FAILED
  echo "$name: $result, $(((SECONDS - started) / 60)) min, $(cat "$copies/$name"/target/surefire-reports/TEST-*.xml 2>/dev/null | grep -c '<testcase ') tests ($copies/$name.log)"
  cat "$copies/$name"/target/test-failures/*.txt 2>/dev/null | cut -c1-400
  [ "$result" = passed ]
}

failed=0
run properties InternalPropertyTest "$@" & properties=$!
run parity CaffeineParityTest,InternalPathParityTest "$@" & parity=$!
run explorer InternalExplorationTest,InternalReentranceTest "$@" & explorer=$!
run overlap InternalOverlapTest,InternalEnduranceTest "$@" & overlap=$!
for group in $properties $parity $explorer $overlap; do
  wait "$group" || failed=1
done
run others "$others" "$@" || failed=1
exit $failed
