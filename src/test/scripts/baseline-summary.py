#!/usr/bin/env python3
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
"""Summarizes a run of linux-baseline.yml (VISION.md, "The Linux baseline"): each group runs its classes several times
on one runner, so every metric comes several times; printed per section (the table's heading in the log) with its
median, the single runs and their spread, so that a change is judged by medians, not by one run.

Usage: first download the run's artifacts, then summarize them:
  gh run download <run id> -D <dir>
  baseline-summary.py <dir>
Reads <dir>/baseline-*/run-*.log (and run.log): the operation tables (p50, p99), the contention and scaling tables, the
propagation and throughput lines the benchmarks print.
"""
import collections, glob, re, statistics, sys

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def number(text):
    return float(text.replace(",", ""))


def collect(directory):
    data = collections.OrderedDict()  # (section, metric) -> values, one per run

    def add(section, metric, value):
        data.setdefault((section, metric), []).append(value)

    logs = sorted(glob.glob(directory + "/baseline-*/run-*.log") + glob.glob(directory + "/baseline-*/run.log"))
    for log in logs:
        lines = [ANSI.sub("", line.rstrip("\n")) for line in open(log, errors="replace")]
        section, mode = None, None
        for i, line in enumerate(lines):
            if line.startswith("| operation"):
                # the section is the last line of text above the table (log stamps and blank lines skipped)
                j = i - 1
                while j > 0 and (not lines[j].strip() or re.match(r"^\d\d:\d\d:", lines[j])
                                 or lines[j].startswith("[")):
                    j -= 1
                section, mode = lines[j].strip(), "operation"
                continue
            if section is None:
                continue
            if line.startswith("| scenario") and "ops/s" in line:
                mode = "contention"
                continue
            if line.startswith("| scenario") and "puts" in line:
                mode = "refusals"
                continue
            if line.startswith("| threads"):
                mode = "scaling"
                continue
            found = re.match(r"propagation of a put to a holder: p50 ([\d,]+) µs, p99 ([\d,]+)", line)
            if found:
                add(section, "propagation p50", number(found[1]))
                add(section, "propagation p99", number(found[2]))
                continue
            found = re.match(r"throughput, 8 threads.*: ([\d,]+) ops/s", line)
            if found:
                add(section, "8 threads ops/s", number(found[1]))
                continue
            if line.startswith("|") and not line.startswith("|--"):
                cells = [cell.strip() for cell in line.strip("|").split("|")]
                if mode == "operation":
                    add(section, cells[0] + " p50", number(cells[1]))
                    add(section, cells[0] + " p99", number(cells[2]))
                elif mode == "contention":
                    add(section, cells[0] + " ops/s", number(cells[1]))
                elif mode == "refusals" and "putAll" in cells[0] and number(cells[1]) > 0:
                    add(section, "putAll contention refused %", 100 * number(cells[5]) / number(cells[1]))
                elif mode == "scaling" and cells[0].isdigit():
                    add(section, "reads " + cells[0] + " threads ops/s", number(cells[1]))
                    add(section, "reads " + cells[0] + " threads p99", number(cells[3]))
                    add(section, "reads " + cells[0] + " threads p50", number(cells[2]))
    return data, len(logs)


def main():
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    data, logs = collect(sys.argv[1])
    print(f"{logs} logs")
    current = None
    for (section, metric), values in data.items():
        if section != current:
            print("\n## " + section)
            current = section
        median = statistics.median(values)
        spread = (max(values) - min(values)) / median * 100 if median else 0
        runs = ", ".join(f"{value:,.0f}" for value in values)
        print(f"  {metric:55s} median {median:>12,.1f}  runs {runs}  spread {spread:.0f}%")


if __name__ == "__main__":
    main()
