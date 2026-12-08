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

Both servers have a public JSON API; no credentials are needed. There is no bundled script: fetch with whatever is at hand (`curl` and `jq` are enough) and keep the downloaded files in a temporary directory. If `jq` is not installed, parse the JSON with a throwaway Python script in that same directory; do not add it to the repository.

Look at the last 2 days unless the user asks for a different period.

1. **List jobs and their builds**, one request per server:

    ```bash
    curl -sfG https://jenkins.thetaphi.de/api/json \
      --data-urlencode 'tree=jobs[name,url,color,builds[number,result,timestamp,url]{0,150}]'
    curl -sfG https://ci-builds.apache.org/job/Lucene/api/json \
      --data-urlencode 'tree=jobs[name,url,color,builds[number,result,timestamp,url]{0,150}]'
    ```

   Keep jobs whose name starts with `Lucene` and whose `color` does not start with `disabled`. `timestamp` is in milliseconds since the epoch. A build failed if its `result` is `FAILURE` or `UNSTABLE`; `null` means it is still running. The `tree` parameter must be URL-encoded, the ASF server rejects it otherwise.

   The ASF server keeps only a handful of builds per job, so the period may not be fully covered there; say so when reporting.

2. **For each failed build**, fetch the console log (`<build url>consoleText`) and take from it:

    - `Checking out Revision <sha> (refs/remotes/origin/<branch>)`: the revision and branch.
    - `Using Java: ...`: the JDK and JVM flags.
    - `Reproduce with: gradlew ...`: one line per failed test, with the seed.
    - `# Internal Error ...` or `# SIG...` followed by `# Problematic frame:`: a JVM crash.
    - `* What went wrong:`: the reason, if the build failed for something other than a test.

   The assertion messages are in `<build url>testReport/api/json?tree=suites[cases[className,name,status,errorDetails]]` (URL-encode the `tree` value here too), in cases with status `FAILED` or `REGRESSION`. It returns 404 if the build has no test report. A crashed test JVM shows up as a pseudo-test named `Gradle Test Run :project:test`; report the crash, not that test.

3. **Group** the failures by test class, by JVM crash signature or by build error, and count the builds each group appears in.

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

Check the local JDK (`java -version`) against the minimum each branch requires. This is `minJava` in `gradle/libs.versions.toml` of that branch; at the time of writing:

| Branch | Minimum JDK |
|---|---|
| `main` | 25 |
| `branch_11x` | 25 |
| `branch_10_6` (10.x; `branch_10x` is retired) | 21 |

If the local JDK is newer than the branch minimum, warn the user before reproducing: the tests then run on a JDK the branch does not target, and the result may differ from Jenkins. For example, `-Ptests.useSecurityManager=true` from a 10.x reproduce line makes the test JVM fail to start on JDK 24 and later; drop that option there and say so. `RUNTIME_JAVA_HOME` runs the tests on a different JDK than the one Gradle uses, see `help/jvms.md`.

For each failure, go through these steps and stop at the first one that fails the test. See `help/tests.md` ("Reiteration") for the options.

1. **Jenkins seed.** Run the `Reproduce with` line with `./gradlew`. Keep the seed, `tests.multiplier`, `tests.asserts`, `tests.nightly` and `tests.vectorsize`. Drop the options that only describe the CI machine: `tests.jvms`, `tests.gui`, `tests.haltonfailure`, `tests.jvmargs` and `tests.linedocsfile`.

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
