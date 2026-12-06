---
name: jenkins-failures
description: Check the Lucene Jenkins servers (jenkins.thetaphi.de and ci-builds.apache.org) for recent failed builds, group repeated failures, and try to reproduce them locally with the Jenkins seed, with test reiteration (tests.iters) and with 20x beasting. Use when asked about Jenkins or CI failures, flaky or failing tests on the build servers, or whether a Jenkins failure reproduces.
---

<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Jenkins failures

Find what is failing on the Lucene Jenkins servers, report the repeated offenders first, then check whether they reproduce locally. This is a read-only investigation: do not fix, commit, push or post anything unless asked to.

## 1. Collect

Run the bundled script from the repository root. It needs only Python 3.11+ and network access.

```bash
python3 .claude/skills/jenkins-failures/jenkins_failures.py --days 2 --json /tmp/jenkins-failures.json
```

- It scans every enabled `Lucene*` job on `https://jenkins.thetaphi.de/` and under `https://ci-builds.apache.org/job/Lucene/`. Use `--root URL` (repeatable) to scan something else, and `--days N` for a different period (default 2).
- It prints a Markdown summary: one row per job, then failures grouped by test class (or by JVM crash signature, or by build error), most builds first. Each occurrence lists the job, build link, branch and revision, the Java version and flags, the assertion message and a cleaned-up reproduce line.
- The ASF server keeps only a handful of builds per job. The summary marks those jobs with "older builds no longer kept"; say so when reporting.

## 2. Summarize

Report to the user before reproducing anything:

- Which jobs failed and how often, and which were clean.
- Repeated offenders: any group seen in two or more builds. Note whether it spans branches, platforms or JDKs, because that separates a real bug from an environment problem.
- JVM crashes (`hs_err`, "Internal Error", `SIGSEGV`) separately. A crash that appears only on one early-access JDK is most likely a JDK bug, not a Lucene one.
- One-off failures last, with their seeds.

Check whether a failure is already fixed before spending time on it: compare the failing revision with the branch head (`git log <revision>..origin/<branch> -- <test or source file>`).

## 3. Reproduce

Reproduce repeated offenders by default; reproduce one-off failures too if the user asks or there are only a few.

Run each failure on the branch it failed on:

- `main` failures in the main checkout, other branches in their own worktree if `git worktree list` shows one (for example `branch_11x`).
- Never switch branches in a checkout with uncommitted changes. If there is no suitable checkout, say so instead of reproducing on a different branch.
- Update the checkout first only if the user asked for that. Otherwise note how far it is from the failing revision.

For each failure, go through these steps and stop at the first one that fails the test. See `help/tests.md` ("Reiteration") for the options.

1. **Jenkins seed.** Run the reproduce line from the summary as is. It keeps the seed, `tests.multiplier`, `tests.asserts`, `tests.nightly` and `tests.vectorsize`, and drops the options that only describe the CI machine.

2. **Reiteration.** Repeat the single test with random seeds, keeping `-Ptests.nightly=true` and `-Ptests.multiplier=N` if the Jenkins line had them:

    ```bash
    ./gradlew :lucene:core:test --tests "org.apache.lucene.search.TestFoo.testBar" -Ptests.iters=200
    ```

3. **Beasting, 20 rounds.** Re-run the whole test class 20 times in separate test tasks, each with its own seed. This also covers randomization done in static initializers, which reiteration does not:

    ```bash
    ./gradlew :lucene:core:beast -Ptests.dups=20 --tests TestFoo
    ```

Replace `:lucene:core` with the project from the Jenkins reproduce line. Run the gradle commands one at a time, not in parallel, and send the output to a file so the failing seed can be read back from it.

Do not try to reproduce JVM crashes unless the same JDK build is installed locally.

## 4. Report

For each failure give one of: reproduced with the Jenkins seed, reproduced by reiteration, reproduced by beasting, or not reproduced. Include:

- The exact command that failed and its seed, or the commands that passed and how many runs they covered.
- The local JDK next to the Jenkins one. A failure that needs a specific JDK, GC or `-XX` flag may not reproduce locally, so "not reproduced" is not the same as "fixed".
- The likely cause only if you looked at the code; otherwise say it is not investigated.
