#!/usr/bin/env python3
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
"""The code axis of the test model (VISION.md, "The test model"): the methods of the core no oracle reaches.

  run     runs the oracles alone under JaCoCo into one report: those that read the in-memory profile once per profile,
          the others once (about an hour; start it in the background, under caffeinate)
  check   compares the methods no oracle reached with the baseline (oracle-unreached.txt next to this script), where
          each has its reason; fails on one not in it, and on an entry reached by now or gone
  list    prints the unreached methods, to fill in the baseline

Methods, not lines: a line moves with every change, a method rarely. A branch no seed takes within a method an oracle
reaches is not seen here; that is what the mutation sweep looks at.

Usage: src/test/scripts/oracle-coverage.py run|check|list
"""
import os
import subprocess
import sys
import xml.etree.ElementTree as ElementTree

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
BASELINE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "oracle-unreached.txt")
REPORT = os.path.join(ROOT, "target", "site", "jacoco", "jacoco.xml")
PACKAGE = "io/github/oberhoff/distributedcaffeine"

# the profiles whose kinds differ (assigning or proposing versions, scanned or fed changes); the property test runs
# every profile itself
PROFILES = ["jdbc", "proposing", "postgresql", "mongodb", "redis"]
# the oracles whose store follows the property inmemory.profile
PROFILED = ("InternalExplorationTest,InternalPathParityTest,InternalInvalidateAllRaceTest,"
            "InternalPollingExplorationTest,InternalSimulationTest")
# the others: the property test, Caffeine's parity, the linearizability tests, the contracts
ONCE = ("InternalPropertyTest#deterministically*,CaffeineParityTest,InternalLinearizability*Test,"
        "InternalCloseContractTest")


def maven(tests, profile=None):
    command = ["mvn", "-o", "-q", "jacoco:prepare-agent", "surefire:test", "-DskipErrorProne",
               "-Dproperty.seeds=10", "-Dparity.seeds=2", "-Dtest=" + tests]
    if profile:
        command.append("-Dinmemory.profile=" + profile)
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
    print(f"{profile or 'once'}: exit {result.returncode}", flush=True)
    return result.returncode


def run():
    exec_file = os.path.join(ROOT, "target", "jacoco.exec")
    if os.path.exists(exec_file):
        os.remove(exec_file)  # JaCoCo appends to it: one report of every run below
    failed = [profile for profile in PROFILES if maven(PROFILED, profile) != 0]
    if maven(ONCE) != 0:
        failed.append("once")
    subprocess.run(["mvn", "-o", "-q", "jacoco:report"], cwd=ROOT, check=True)
    print("report:", REPORT)
    if failed:
        print("oracles failing in:", ", ".join(failed), "(the report still counts what they reached)")


def unreached():
    methods = set()
    for package in ElementTree.parse(REPORT).getroot().iter("package"):
        if package.get("name") != PACKAGE:
            continue  # the core; the adapters have their own explorers and contracts
        for clazz in package.iter("class"):
            name = clazz.get("name").split("/")[-1]
            for method in clazz.iter("method"):
                counters = {c.get("type"): int(c.get("covered")) for c in method.iter("counter")}
                if counters.get("INSTRUCTION", 0) == 0 and not method.get("name").startswith("lambda$"):
                    methods.add(f"{name}.{method.get('name')}{method.get('desc')}")
    return methods


def baseline():
    entries = {}
    if os.path.exists(BASELINE):
        for line in open(BASELINE, encoding="utf-8"):
            line = line.rstrip("\n")
            if line.strip() and not line.startswith("#"):
                method, _, reason = line.partition("  # ")
                entries[method.strip()] = reason.strip()
    return entries


def check():
    found, named = unreached(), baseline()
    new = sorted(found - named.keys())
    stale = sorted(named.keys() - found)
    unreasoned = sorted(method for method, reason in named.items() if not reason)
    for title, methods in (("reached by no oracle, not in the baseline", new),
                           ("in the baseline, reached by now or gone", stale),
                           ("in the baseline without a reason", unreasoned)):
        if methods:
            print(f"{title} ({len(methods)}):")
            for method in methods:
                print("  " + method)
    print(f"{len(found)} methods reached by no oracle, {len(named)} named in the baseline")
    return 1 if new or stale or unreasoned else 0


def listing():
    named = baseline()
    for method in sorted(unreached()):
        print(f"{method}  # {named.get(method, '')}")


if __name__ == "__main__":
    action = sys.argv[1] if len(sys.argv) > 1 else ""
    if action == "run":
        run()
    elif action == "check":
        sys.exit(check())
    elif action == "list":
        listing()
    else:
        print(__doc__)
        sys.exit(2)
