#!/usr/bin/env python3
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
"""Mutation testing of what changed: PIT over the core's methods with a changed line only (VISION.md, "Mutation testing").

A run over the whole core takes most of a day; one over the methods changed since a commit takes minutes to hours. The
methods come from the line tables of the compiled classes (lambdas included), the lines from a diff with the commit.
Prints Maven's arguments, to be run after a compile, in a copy of the tree in which nothing else runs:

  mvn -q test-compile
  src/test/scripts/mutation-changed.py --base <commit> --repository <path of the git repository> > arguments.txt
  xargs mvn -Pmutation org.pitest:pitest-maven:mutationCoverage < arguments.txt
  src/test/scripts/mutation-survivors.py --source src/main/java

  --base        the commit to compare with
  --repository  the repository that has it (default: this directory), for a copy without one
"""
import difflib
import os
import re
import subprocess
import sys

SOURCES = "src/main/java/io/github/oberhoff/distributedcaffeine"
CLASSES = "target/classes/io/github/oberhoff/distributedcaffeine"
PACKAGE = "io.github.oberhoff.distributedcaffeine"


def changed_lines(name, base, repository):
    before = subprocess.run(["git", "-C", repository, "show", f"{base}:{SOURCES}/{name}"], capture_output=True, text=True)
    with open(os.path.join(SOURCES, name)) as file:
        now = file.read().splitlines()
    if before.returncode != 0:
        return set(range(1, len(now) + 1))
    changed = set()
    matcher = difflib.SequenceMatcher(None, before.stdout.splitlines(), now, autojunk=False)
    for kind, _, _, start, end in matcher.get_opcodes():
        if kind != "equal":
            # lines only taken out: the ones around them
            changed.update(range(start + 1, end + 1) if end > start else (start, start + 1))
    return {line for line in changed if 0 < line <= len(now) and not now[line - 1].strip().startswith("//")}


def methods(class_file):
    """The methods of a class, each with the lines of its code."""
    output = subprocess.run(["javap", "-p", "-c", "-l", class_file], capture_output=True, text=True, check=True).stdout
    found = {}
    current = None
    for line in output.splitlines():
        method = re.match(r"^  \S.*?([\w$<>]+)\(.*\).*;$", line)
        if method:
            name = method.group(1)
            simple = os.path.basename(class_file)[:-len(".class")]
            current = "<init>" if name.split("$")[-1] == simple.split("$")[-1] else name
            found.setdefault(current, set())
        elif line.startswith("  static {}"):
            current = "<clinit>"
            found.setdefault(current, set())
        else:
            number = re.match(r"^\s+line (\d+): \d+$", line)
            if number and current:
                found[current].add(int(number.group(1)))
    return found


def main(arguments):
    base = None
    repository = "."
    rest = list(arguments)
    while rest:
        argument = rest.pop(0)
        if argument == "--base":
            base = rest.pop(0)
        elif argument == "--repository":
            repository = rest.pop(0)
        else:
            sys.exit(__doc__)
    if base is None:
        sys.exit(__doc__)
    targets, kept, others = [], set(), set()
    for name in sorted(os.listdir(SOURCES)):
        if not name.startswith("Internal") or not name.endswith(".java"):
            continue
        lines = changed_lines(name, base, repository)
        if not lines:
            continue
        top = name[:-len(".java")]
        for class_file in sorted(os.listdir(CLASSES)):
            if class_file == top + ".class" or class_file.startswith(top + "$"):
                of_class = methods(os.path.join(CLASSES, class_file))
                changed = {method for method, at in of_class.items() if at & lines}
                if changed:
                    targets.append(f"{PACKAGE}.{class_file[:-len('.class')]}")
                    kept |= changed
                    others |= of_class.keys() - changed
                    print(class_file, sorted(changed), file=sys.stderr)
    # by name alone, as PIT excludes them: one of the same name changed elsewhere is mutated as well
    excluded = sorted(others - kept)
    if not targets:
        sys.exit("nothing of the core changed")
    print("'-DtargetClasses=" + ",".join(targets) + "'")
    print("'-DexcludedMethods=" + ",".join(excluded) + "'")


if __name__ == "__main__":
    main(sys.argv[1:])
