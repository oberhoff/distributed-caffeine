#!/usr/bin/env python3
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
"""The mutants a mutation run left alive, for their triage (VISION.md, systematic verification, phase 5).

Reads PIT's report (target/pit-reports/mutations.xml, or the path given) and prints the mutants that survived or that
no test reached, grouped by class and method, with the totals per status and per class. Mutants of kinds that are
usually no gap of the tests (a log call or a close removed, toString, hashCode) are marked "likely noise": each still
needs its reason, but after the others.

Usage: src/test/scripts/mutation-survivors.py [mutations.xml] [--class InternalCore] [--all] [--source src/main/java]
  --class   only the classes whose simple name starts with this
  --all     the noise too (left out of the listing by default, counted in the totals)
  --source  the sources the run mutated: each mutant shown with its line. Those of the run's own copy, as the line
            numbers are the run's and the tree may have moved on since
"""
import collections
import os
import sys
import xml.etree.ElementTree as ElementTree

NOISE = (
    "System$Logger::log",
    "Logger::log",
    "::close",
    "toString",
    "hashCode",
)


def noise(mutant):
    text = mutant["description"] + " " + mutant["method"]
    return any(marker in text for marker in NOISE)


def main(arguments):
    path = "target/pit-reports/mutations.xml"
    only = None
    everything = False
    source = None
    rest = list(arguments)
    while rest:
        argument = rest.pop(0)
        if argument == "--class":
            only = rest.pop(0)
        elif argument == "--all":
            everything = True
        elif argument == "--source":
            source = rest.pop(0)
        else:
            path = argument
    root = ElementTree.parse(path).getroot()
    statuses = collections.Counter()
    open_per_class = collections.Counter()
    listed = collections.defaultdict(list)
    for element in root:
        mutated = element.findtext("mutatedClass")
        simple = mutated.rsplit(".", 1)[-1]
        top = simple.split("$")[0]
        if only and not top.startswith(only):
            continue
        status = element.get("status")
        statuses[status] += 1
        if status not in ("SURVIVED", "NO_COVERAGE"):
            continue
        mutant = {
            "status": "survived" if status == "SURVIVED" else "no test",
            "method": element.findtext("mutatedMethod"),
            "line": int(element.findtext("lineNumber")),
            "description": element.findtext("description"),
            "file": os.path.join(mutated.rsplit(".", 1)[0].replace(".", os.sep), element.findtext("sourceFile")),
        }
        open_per_class[top] += 1
        if everything or not noise(mutant):
            listed[(simple, mutant["method"])].append(mutant)
    total = sum(statuses.values())
    killed = statuses["KILLED"] + statuses["TIMED_OUT"] + statuses["MEMORY_ERROR"]
    print(f"{total} mutants: " + ", ".join(f"{count} {status.lower()}" for status, count in statuses.most_common()))
    if total:
        print(f"killed (failing, timed out or out of memory): {killed} ({100 * killed // total}%)")
    print()
    print("open per class: " + ", ".join(f"{name} {count}" for name, count in open_per_class.most_common()))
    shown = sum(len(mutants) for mutants in listed.values())
    hidden = sum(open_per_class.values()) - shown
    print(f"listed: {shown}" + (f" ({hidden} likely noise left out, --all shows them)" if hidden else ""))
    def first_line(item):
        return item[0][0], min(m["line"] for m in item[1])

    lines = {}

    def line_of(mutant):
        if mutant["file"] not in lines:
            try:
                with open(os.path.join(source, mutant["file"]), encoding="utf-8") as file:
                    lines[mutant["file"]] = file.read().splitlines()
            except OSError:
                lines[mutant["file"]] = []
        text = lines[mutant["file"]]
        return text[mutant["line"] - 1].strip() if 0 < mutant["line"] <= len(text) else "(line not found)"

    for (simple, method), mutants in sorted(listed.items(), key=first_line):
        print()
        print(f"{simple}#{method}")
        for mutant in sorted(mutants, key=lambda m: m["line"]):
            marker = " (likely noise)" if noise(mutant) else ""
            print(f"  {mutant['line']:5d} {mutant['status']:8s} {mutant['description']}{marker}")
            if source:
                print(f"        | {line_of(mutant)}")


if __name__ == "__main__":
    main(sys.argv[1:])
