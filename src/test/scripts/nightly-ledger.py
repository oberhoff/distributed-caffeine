#!/usr/bin/env python3
# Copyright © 2023-2026 Dr. Andreas Oberhoff, licensed under the Apache License, Version 2.0
"""The nightly failure ledger (VISION.md, "Open work", Robustness): every test that failed in a nightly's first
attempt, one row per test, with how often and when last, so that a failure is matched against what is known before
anyone investigates it again, and a fix that recurs shows.

Reads the runs of nightly-full-matrix-tests.yml through the GitHub CLI (gh, logged in): the failed jobs of each run's
first attempt, their tests from the annotations the workflow writes, and for a job without one its log, classified
(Maven dependencies, timeout, container start, JVM fork, resources). Every answer and log is cached, so a second run
reads only what is new. GitHub's API answers 502 now and then: retried.

Usage: nightly-ledger.py [--runs N] [--cache DIR] [--repo OWNER/NAME]
  --runs   the latest N nightly runs (default 30)
  --cache  where answers and logs are kept (default: <temp dir>/distributed-caffeine-ledger)
Prints the nights and the tests by frequency; writes ledger.json (every occurrence) into the cache directory. The
kind and status of each row (product, test timing, test model, infrastructure; fixed, watch) are a reader's judgment
and go into VISION.md by hand.
"""
import argparse, collections, json, os, re, subprocess, tempfile, time

WORKFLOW = "nightly-full-matrix-tests.yml"
ANSI = re.compile(r"\x1b\[[0-9;]*m")
STAMP = re.compile(r"^\d{4}-\d\d-\d\dT[0-9:.]+Z ")
# what a job that ran no test failed on, by its log, in this order (a log mentions much: the first match decides)
INFRASTRUCTURE = [
    (r"status code: 429|Too Many Requests|Unresolveable build extension|Could not (resolve|collect) dependencies"
     r"|Could not transfer artifact", "Maven dependencies"),
    (r"has exceeded the maximum execution time|timed out after", "timeout"),
    (r"ContainerLaunchException|Could not start container|Container startup failed|toomanyrequests|pull access",
     "container start"),
    (r"There was a timeout or other error in the fork|The forked VM terminated", "JVM fork"),
    (r"OutOfMemoryError|No space left", "resources"),
]


class GitHub:
    def __init__(self, repo, cache):
        self.repo, self.cache = repo, cache
        os.makedirs(cache, exist_ok=True)

    def get(self, path, key=None, raw=False):
        """gh api with retries; cached under the key, if one is given (answers that cannot change any more)."""
        cached = os.path.join(self.cache, key) if key else None
        if cached and os.path.exists(cached):
            data = open(cached, encoding="utf-8", errors="replace").read()
            return data if raw else json.loads(data)
        args = ["gh", "api", path.replace("{repo}", self.repo)]
        if path.endswith("/logs"):
            args.append("--allow-escape-sequences")  # logs carry colour codes, stripped below
        for attempt in range(6):
            p = subprocess.run(args, capture_output=True, text=True, errors="replace")
            if p.returncode == 0:
                if cached:
                    open(cached, "w", encoding="utf-8").write(p.stdout)
                return p.stdout if raw else json.loads(p.stdout)
            if "404" in p.stderr or "410" in p.stderr:
                return None  # e.g. a log past its retention
            time.sleep(5 * (attempt + 1))
        raise RuntimeError(f"gh api {path} failed: {p.stderr.strip()}")


def from_log(github, job_id):
    """The failed tests of a job without test annotations, from its log; else what kept it from testing."""
    log = github.get(f"repos/{{repo}}/actions/jobs/{job_id}/logs", key=f"log-{job_id}.txt", raw=True)
    if log is None:
        return [("(log expired)", "unknown")]
    lines = [STAMP.sub("", ANSI.sub("", line)) for line in log.splitlines()]
    tests = []
    for line in lines:
        found = re.search(r"\[ERROR\] (\S+?)(?:\(.*\))?(?:\[\d+\])? -- Time elapsed.*<<< (FAILURE|ERROR)", line)
        if found:
            parts = found.group(1).rsplit(".", 2)
            test = (parts[-2] + " › " + parts[-1], "test")
            if test not in tests:
                tests.append(test)
    if tests:
        return tests
    text = "\n".join(lines)
    for pattern, label in INFRASTRUCTURE:
        if re.search(pattern, text, re.IGNORECASE):
            return [(f"({label})", "infrastructure")]
    errors = [line for line in lines if "[ERROR]" in line]
    return [("(unclassified: " + (errors[0][:100] if errors else "no [ERROR] line") + ")", "unknown")]


def first_attempt_failures(github, run_id):
    jobs = github.get(f"repos/{{repo}}/actions/runs/{run_id}/attempts/1/jobs?per_page=100", key=f"jobs-{run_id}-1.json")
    found = []
    for job in jobs["jobs"]:
        if job["conclusion"] not in ("failure", "timed_out"):
            continue
        annotations = github.get(f"repos/{{repo}}/check-runs/{job['id']}/annotations",
                                 key=f"ann-{job['id']}.json") or []
        tests = [(re.sub(r" › \[\d+\].*$", "", a["title"]), a["message"].split("\n")[0][:160])
                 for a in annotations
                 if a["annotation_level"] == "failure" and a["title"] and "Process completed" not in a["message"]]
        for test, message in tests or from_log(github, job["id"]):
            found.append({"job": job["name"], "job_id": job["id"], "test": test, "message": message})
    return found


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--runs", type=int, default=30)
    parser.add_argument("--cache", default=os.path.join(tempfile.gettempdir(), "distributed-caffeine-ledger"))
    parser.add_argument("--repo", default="oberhoff/distributed-caffeine")
    options = parser.parse_args()
    github = GitHub(options.repo, options.cache)

    runs = json.loads(subprocess.run(
        ["gh", "run", "list", "--repo", options.repo, "--workflow", WORKFLOW, "-L", str(options.runs),
         "--json", "databaseId,createdAt,headSha,status"], capture_output=True, text=True, check=True).stdout)
    nights, occurrences = [], []
    for run in runs:
        info = github.get(f"repos/{{repo}}/actions/runs/{run['databaseId']}")  # not cached: a rerun changes it
        if run["status"] != "completed" and info["run_attempt"] == 1:
            continue  # still running its first attempt
        failed = (first_attempt_failures(github, run["databaseId"])
                  if info["run_attempt"] > 1 or info["conclusion"] == "failure" else [])
        night = run["createdAt"][:10]
        nights.append((night, run["headSha"][:7], info["run_attempt"], len({f["job"] for f in failed})))
        for failure in failed:
            failure.update(night=night, run=run["databaseId"], sha=run["headSha"][:7])
            occurrences.append(failure)
    with open(os.path.join(options.cache, "ledger.json"), "w") as out:
        json.dump({"nights": nights, "occurrences": occurrences}, out, indent=1)

    print(f"{len(nights)} nights, {sum(1 for night in nights if night[3])} with first-attempt failures\n")
    for night, sha, attempts, jobs in nights:
        print(f"  {night} {sha} attempts {attempts} failed jobs {jobs}")
    by_test = collections.OrderedDict()
    for occurrence in sorted(occurrences, key=lambda o: o["night"]):
        by_test.setdefault(occurrence["test"], []).append(occurrence)
    print("\nby test (most frequent first):")
    for test, seen in sorted(by_test.items(), key=lambda kv: (-len(kv[1]), kv[1][-1]["night"])):
        print(f"\n  {len(seen)}x  last {seen[-1]['night']}  {test}")
        print(f"      jobs: {', '.join(sorted({o['job'].replace('Test ', '') for o in seen}))}")
        print(f"      e.g.: {seen[-1]['message']}")


if __name__ == "__main__":
    main()
