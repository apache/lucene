#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Collects recent failed Lucene builds from Jenkins and groups them by failure.

Reads the public Jenkins JSON API (no credentials), fetches the test report and
console log of every build that did not succeed, and prints a Markdown summary
with the failures that repeat listed first. Use --json to also save the raw data.
"""

import argparse
import datetime as dt
import json
import re
import shlex
import sys
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from typing import Any

# Each root is a Jenkins view or folder; every enabled job below it whose name
# starts with "Lucene" is checked.
DEFAULT_ROOTS = [
    "https://jenkins.thetaphi.de/",
    "https://ci-builds.apache.org/job/Lucene/",
]

USER_AGENT = "lucene-jenkins-failures"

# Options of the Jenkins "Reproduce with" line that only describe the CI machine.
LOCAL_ONLY_OPTIONS = (
    "-Ptests.jvms=",
    "-Ptests.gui=",
    "-Ptests.haltonfailure=",
    "-Ptests.jvmargs=",
    "-Ptests.linedocsfile=",
)

RE_REVISION = re.compile(r"Checking out Revision (\w+) \(refs/remotes/origin/([^)]+)\)")
RE_JAVA = re.compile(r"^Using Java: (.*)$", re.MULTILINE)
RE_REPRODUCE = re.compile(r"^\s*Reproduce with: (gradlew .*)$", re.MULTILINE)
RE_CRASH = re.compile(
    r"^#\s+((?:Internal Error|SIG[A-Z]+) .*?)(?:, pid=.*)?$", re.MULTILINE
)
RE_CRASH_FRAME = re.compile(r"^# Problematic frame:\n# (.*)$", re.MULTILINE)
RE_WENT_WRONG = re.compile(r"^\* What went wrong:\n(.*)$", re.MULTILINE)
RE_TESTS_FILTER = re.compile(r'--tests "([^"]+)"')


def fetch(url: str) -> bytes | None:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return response.read()
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def fetch_json(url: str, tree: str) -> Any:
    data = fetch(
        url.rstrip("/") + "/api/json?tree=" + urllib.parse.quote(tree, safe="[],")
    )
    return None if data is None else json.loads(data)


def local_reproduce_line(line: str) -> str:
    """Turns a Jenkins "Reproduce with" line into one that makes sense on a developer machine."""
    try:
        args = shlex.split(line)
    except ValueError:
        return line
    kept = [a for a in args[1:] if not a.startswith(LOCAL_ONLY_OPTIONS)]
    return "./gradlew " + shlex.join(kept)


def describe_build(job: str, build: dict[str, Any]) -> dict[str, Any]:
    """Fetches the details of one failed build and returns the list of its failures."""
    url = build["url"]
    console = (fetch(url + "consoleText") or b"").decode("utf-8", "replace")

    revision = RE_REVISION.search(console)
    java = RE_JAVA.search(console)
    info: dict[str, Any] = {
        "job": job,
        "number": build["number"],
        "url": url,
        "result": build["result"],
        "time": dt.datetime.fromtimestamp(build["timestamp"] / 1000, dt.UTC).strftime(
            "%Y-%m-%d %H:%M"
        ),
        "revision": revision.group(1)[:11] if revision else None,
        "branch": revision.group(2) if revision else None,
        "java": java.group(1).strip()
        if java
        else (build.get("description") or "").replace("Java: ", ""),
        "failures": [],
    }

    reproduce: dict[str, str] = {}
    for line in RE_REPRODUCE.findall(console):
        test = RE_TESTS_FILTER.search(line)
        if test:
            reproduce[test.group(1)] = local_reproduce_line(line)

    crash = RE_CRASH.search(console)
    if crash:
        frame = RE_CRASH_FRAME.search(console)
        info["failures"].append(
            {
                "kind": "jvm-crash",
                "key": "JVM crash: " + crash.group(1).strip(),
                "test": None,
                "message": frame.group(1).strip() if frame else "",
                "reproduce": None,
            }
        )

    report = fetch_json(
        url + "testReport", "suites[cases[className,name,status,errorDetails]]"
    )
    seen = set()
    for suite in (report or {}).get("suites", []):
        for case in suite["cases"]:
            if case["status"] not in ("FAILED", "REGRESSION"):
                continue
            name = case["className"] + "." + case["name"]
            # A crashed test JVM is reported as a pseudo-test named after the gradle task.
            if name in seen or (crash and "Gradle Test Run" in name):
                continue
            seen.add(name)
            info["failures"].append(
                {
                    "kind": "test",
                    "key": case["className"],
                    "test": name,
                    "message": " ".join((case.get("errorDetails") or "").split())[:300],
                    "reproduce": reproduce.get(name),
                }
            )

    # No test report (or an empty one): fall back to what the console says.
    if not info["failures"]:
        for name, line in reproduce.items():
            info["failures"].append(
                {
                    "kind": "test",
                    "key": name.rsplit(".", 1)[0],
                    "test": name,
                    "message": "",
                    "reproduce": line,
                }
            )
    if not info["failures"]:
        wrong = RE_WENT_WRONG.search(console)
        reason = (
            wrong.group(1).strip()
            if wrong
            else "no failure details found in the console log"
        )
        info["failures"].append(
            {
                "kind": "build",
                "key": "Build failure: " + reason,
                "test": None,
                "message": "",
                "reproduce": None,
            }
        )
    return info


def collect(
    roots: list[str], days: float, max_builds: int
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    cutoff = dt.datetime.now(dt.UTC).timestamp() * 1000 - days * 86400 * 1000
    jobs, failed = [], []
    for root in roots:
        tree = (
            "jobs[name,url,color,builds[number,result,timestamp,url,description]{0,%d}]"
            % max_builds
        )
        listing = fetch_json(root, tree)
        if listing is None:
            print("WARNING: could not list jobs at " + root, file=sys.stderr)
            continue
        for job in listing["jobs"]:
            if not job["name"].startswith("Lucene") or job.get(
                "color", "disabled"
            ).startswith("disabled"):
                continue
            builds = [b for b in job.get("builds", []) if b["timestamp"] >= cutoff]
            bad = [b for b in builds if b["result"] in ("FAILURE", "UNSTABLE")]
            oldest = min((b["timestamp"] for b in job.get("builds", [])), default=None)
            jobs.append(
                {
                    "name": job["name"],
                    "url": job["url"],
                    "builds": len(builds),
                    "failed": len(bad),
                    "running": sum(1 for b in builds if b["result"] is None),
                    "aborted": sum(1 for b in builds if b["result"] == "ABORTED"),
                    # True if Jenkins no longer keeps builds for the whole requested period.
                    "truncated": oldest is not None
                    and oldest > cutoff
                    and len(job.get("builds", [])) < max_builds,
                }
            )
            for build in bad:
                print(
                    "Fetching %s #%s" % (job["name"], build["number"]), file=sys.stderr
                )
                failed.append(describe_build(job["name"], build))
    return jobs, failed


def aggregate(failed: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[str, dict[str, Any]] = {}
    for build in failed:
        for failure in build["failures"]:
            group = groups.setdefault(
                failure["key"],
                {"key": failure["key"], "kind": failure["kind"], "occurrences": []},
            )
            group["occurrences"].append(
                {
                    **failure,
                    "build": {k: v for k, v in build.items() if k != "failures"},
                }
            )
    for group in groups.values():
        group["builds"] = len({o["build"]["url"] for o in group["occurrences"]})
        group["branches"] = sorted(
            {o["build"]["branch"] or "?" for o in group["occurrences"]}
        )
    return sorted(groups.values(), key=lambda g: (-g["builds"], g["key"]))


def print_markdown(
    jobs: list[dict[str, Any]], groups: list[dict[str, Any]], days: float
) -> None:
    print("# Jenkins failures, last %g day(s)\n" % days)
    print("| Job | Builds | Failed | Notes |")
    print("|---|---|---|---|")
    for job in jobs:
        notes = []
        if job["running"]:
            notes.append("%d running" % job["running"])
        if job["aborted"]:
            notes.append("%d aborted" % job["aborted"])
        if job["truncated"]:
            notes.append("older builds no longer kept")
        print(
            "| %s | %d | %d | %s |"
            % (job["name"], job["builds"], job["failed"], ", ".join(notes))
        )

    if not groups:
        print("\nNo failed builds.")
        return

    print("\n## Failures, most frequent first\n")
    for group in groups:
        print(
            "### %s: %d build(s), branches: %s\n"
            % (group["key"], group["builds"], ", ".join(group["branches"]))
        )
        by_test = defaultdict(list)
        for occurrence in group["occurrences"]:
            by_test[occurrence["test"]].append(occurrence)
        for test, occurrences in sorted(by_test.items(), key=lambda e: e[0] or ""):
            if test:
                print("- `%s`" % test.rsplit(".", 1)[-1])
            for o in occurrences:
                b = o["build"]
                indent = "    " if test else ""
                print(
                    "%s- %s [#%s](%s), %s, %s @ %s, Java %s"
                    % (
                        indent,
                        b["job"],
                        b["number"],
                        b["url"],
                        b["time"],
                        b["branch"],
                        b["revision"],
                        b["java"],
                    )
                )
                if o["message"]:
                    print("%s    - `%s`" % (indent, o["message"].replace("`", "'")))
                if o["reproduce"]:
                    print("%s    - `%s`" % (indent, o["reproduce"]))
        print()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--days", type=float, default=2, help="how far back to look (default: 2)"
    )
    parser.add_argument(
        "--root",
        action="append",
        help="Jenkins view or folder URL to scan; repeatable (default: both Lucene servers)",
    )
    parser.add_argument(
        "--max-builds",
        type=int,
        default=150,
        help="most recent builds to consider per job (default: 150)",
    )
    parser.add_argument(
        "--json", metavar="FILE", help="also write the collected data to FILE as JSON"
    )
    args = parser.parse_args()

    jobs, failed = collect(args.root or DEFAULT_ROOTS, args.days, args.max_builds)
    groups = aggregate(failed)
    if args.json:
        with open(args.json, "w", encoding="utf-8") as out:
            json.dump(
                {"days": args.days, "jobs": jobs, "failures": groups}, out, indent=2
            )
    print_markdown(jobs, groups, args.days)


if __name__ == "__main__":
    main()
