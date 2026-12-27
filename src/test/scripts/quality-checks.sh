#!/usr/bin/env bash
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
#
# The static checks before a state is called ready to commit (VISION.md, "How we work on it"), each local, without an
# account anywhere: Error Prone and the dependencies' check (the build's, which test runs skip), SonarQube, and
# IntelliJ's inspections including the global ones the editor shows only per file (unused declarations, a method that
# can be void, a class that can be a record). The tests a change needs are run separately: which ones depends on the
# change.
#
# Usage: quality-checks.sh [-s] [-i]
#   -s  without SonarQube        -i  without IntelliJ
# SonarQube: a local server (e.g. the sonarqube:community image on port 9000) and a token of a user allowed to analyze
#   SONAR_TOKEN (required), SONAR_HOST_URL (default http://localhost:9000), SONAR_PROJECT (default distributed-caffeine)
# IntelliJ: an installed IDE, run headless next to an open one, in configuration directories of its own (its "qodana"
#   command, which imports the Maven project itself; the plain inspect.sh does not)
#   IDEA (default: macOS's /Applications/IntelliJ IDEA.app/Contents/MacOS/idea; on Linux bin/idea.sh)
#   IDEA_PLUGINS (optional): the IDE's plugins directory, so that the checks know the same plugins as the IDE
#   IDEA_JDK_TABLE (optional): the IDE's options/jdk.table.xml, so that the project's JDK resolves
# Prints what each check found; exit status 1 if any found something.
set -u
shopt -s nullglob

root=$(cd "$(dirname "$0")/../../.." && pwd)
usage() { awk 'NR > 2 && /^#/ { sub(/^# ?/, ""); print; next } NR > 2 { exit }' "$0"; }
sonar=1 idea=1
while getopts si option; do
  case $option in s) sonar= ;; i) idea= ;; *) usage; exit 2 ;; esac
done
temp=${TMPDIR:-/tmp}
work=$(mktemp -d "${temp%/}/distributed-caffeine-checks.XXXXXX")
cd "$root" || exit 1
found=0

echo "== Error Prone"
# not quiet: Maven's -q drops the compiler's warnings, the very lines listed below when the compile fails
if mvn -B -Djacoco.skip=true test-compile > "$work/errorprone.log" 2>&1; then
  echo "clean"
else
  grep -E "(WARNING|ERROR).*\.java" "$work/errorprone.log" | sed 's#.*/src/#src/#' | head -40
  found=1
fi

# the build's own check, at verify, which no test run reaches: a class used from a dependency only another one brings
echo "== Dependencies"
if mvn -B dependency:analyze-only@analyze-dependencies > "$work/dependencies.log" 2>&1; then
  echo "clean"
else
  grep -E "ERROR" "$work/dependencies.log" | head -10
  found=1
fi

if [[ -n $sonar ]]; then
  echo "== SonarQube"
  host=${SONAR_HOST_URL:-http://localhost:9000} project=${SONAR_PROJECT:-distributed-caffeine}
  if [[ -z ${SONAR_TOKEN:-} ]]; then
    echo "skipped: SONAR_TOKEN not set"
  elif mvn -B -DskipErrorProne org.sonarsource.scanner.maven:sonar-maven-plugin:sonar "-Dsonar.host.url=$host" \
      "-Dsonar.token=$SONAR_TOKEN" "-Dsonar.projectKey=$project" > "$work/sonar.log" 2>&1; then
    # the server processes the report after the scan: this scan's own task done, then the issues are current (an
    # empty queue is not enough: the report may not have been queued yet, and the issues read were the last scan's)
    task=$(sed -n 's/.*api\/ce\/task?id=\([A-Za-z0-9_-]*\).*/\1/p' "$work/sonar.log" | tail -1)
    for _ in $(seq 1 60); do
      status=$(curl -s -u "$SONAR_TOKEN:" "$host/api/ce/task?id=$task" \
        | python3 -c 'import json,sys; print(json.load(sys.stdin).get("task", {}).get("status", ""))')
      [[ $status == SUCCESS || $status == FAILED || $status == CANCELED ]] && break
      sleep 3
    done
    curl -s -u "$SONAR_TOKEN:" "$host/api/issues/search?componentKeys=$project&issueStatuses=OPEN,CONFIRMED&ps=500" \
      | python3 -c '
import json, sys
issues = json.load(sys.stdin)
print(issues["total"], "open")
for issue in issues["issues"]:
    where = issue["component"].split(":", 1)[1] + ":" + str(issue.get("line", ""))
    print(" ", issue["rule"], where, issue["message"][:140])
sys.exit(1 if issues["total"] else 0)' || found=1
  else
    echo "the scan failed, see $work/sonar.log"
    found=1
  fi
fi

if [[ -n $idea ]]; then
  echo "== IntelliJ"
  ide=${IDEA:-"/Applications/IntelliJ IDEA.app/Contents/MacOS/idea"}
  if [[ ! -x $ide ]]; then
    echo "skipped: no IDE at '$ide' (IDEA)"
  else
    mkdir -p "$work/idea/config/options" "$work/idea/system" "$work/idea/log" "$work/project" "$work/results"
    {
      echo "idea.config.path=$work/idea/config"
      echo "idea.system.path=$work/idea/system"
      echo "idea.log.path=$work/idea/log"
      [[ -n ${IDEA_PLUGINS:-} ]] && echo "idea.plugins.path=$IDEA_PLUGINS"
    } > "$work/idea/idea.properties"
    [[ -n ${IDEA_JDK_TABLE:-} ]] && cp "$IDEA_JDK_TABLE" "$work/idea/config/options/"
    rsync -a --exclude target "$root/" "$work/project/"
    IDEA_PROPERTIES=$work/idea/idea.properties "$ide" qodana --profile-name "Project Default" \
      "$work/project" "$work/results" > "$work/idea.log" 2>&1
    if [[ ! -f $work/results/qodana.sarif.json ]]; then
      echo "no results, see $work/idea.log"
      found=1
    else
      python3 - "$work/results/qodana.sarif.json" <<'EOF' || found=1
import json, sys
# known and accepted: prose checks (Grazie, Markdown); JMH and JUnit entry points the inspection cannot see as used
# (experiments); a reflective access PostgresAdapter needs, which the interactive IDE calls redundant
def noise(rule, path):
    return (rule in ("GrazieInspection", "GrazieStyle") or rule.startswith("Markdown")
            or (rule == "unused" and "/experiments/" in path)
            or (rule == "Java9ReflectionClassVisibility" and path.endswith("PostgresAdapter.java")))
found = []
for result in json.load(open(sys.argv[1]))["runs"][0]["results"]:
    location = result["locations"][0]["physicalLocation"]
    path = location["artifactLocation"]["uri"]
    if not noise(result["ruleId"], path):
        found.append(f'  {result["ruleId"]} {path}:{location.get("region", {}).get("startLine", "")} '
                     f'{result["message"]["text"][:140]}')
print(len(found), "found")
print("\n".join(found))
sys.exit(1 if found else 0)
EOF
    fi
  fi
fi

echo "== logs and results in $work"
exit $found
