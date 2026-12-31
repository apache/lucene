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

# Threat model

This file configures Anthropic's OSS Scanner for Apache Lucene. It deliberately does not restate
the project's security policy.

**Read `SECURITY.md` at the root of this repository (`/src/SECURITY.md`) before anything else.**
Its "Scope and Threat Model" section is the authoritative definition of what Lucene trusts, what
is out of scope and what is in scope. Everything below only adds what the scanner needs on top of
it. Where the two disagree, `SECURITY.md` wins, with the one exception below.

**This scanner is permitted to run and to report.** `SECURITY.md` asks people not to send automated
scanner reports. That request does not apply to Anthropic's OSS Scanner: the Lucene PMC has
enrolled the project, so the scanner may analyze the code, run automated tests against it in its
own environment and send its findings to the project's private security list. Everything else in
`SECURITY.md`, the scope in particular, applies to its reports in full.

## What this project does and where untrusted input enters

See `SECURITY.md`. In short: Lucene is an embedded search library, and the downstream application
owns authentication, authorization, transport and input sanitization. Index files, file paths,
configuration and other caller-provided data are trusted.

## Components that matter most / least

- Most: `lucene/core`, then the query parsers (`lucene/queryparser`), analyzers
  (`lucene/analysis/*`) and the other published modules under `lucene/`.
- Out of scope: test code and the test framework (`lucene/test-framework`, every `src/test`),
  `lucene/benchmark`, `lucene/benchmark-jmh`, `lucene/demo`, `lucene/luke`, the build itself
  (`build-tools/`, `gradle/`, `dev-tools/`) and third-party dependencies.

## How to exercise it

- The image has every module compiled and Gradle runs offline. Only one JDK is installed:
  the minimum version Lucene requires (`minJava` in `gradle/libs.versions.toml`).
- Run one test class with `./gradlew -p lucene/core test --tests "TestVersion"`. See
  `help/tests.md` for filtering, seeds (`-Ptests.seed=...`) and other options. Avoid running
  whole modules: the machine is small and `lucene/core` alone has thousands of tests.
- The simplest reproducer is a test extending `LuceneTestCase` in the affected module's
  `src/test`, with a fixed seed when randomization matters.

## How you rate severity

Apply the scope in `SECURITY.md` first, then rate what remains:

- Critical: code execution, or memory corruption outside the Java heap's safety guarantees (for
  example through the foreign memory or vectorized code paths), reachable through an API that
  Lucene documents as safe for untrusted input, with documented limits in place.
- High: another break of an explicitly documented guarantee under correct usage, for example a
  documented limit (timeout, clause limit, `maxDeterminizedStates`, length limit) that can be
  bypassed so that bounded input still causes unbounded resource use.
- Medium: a break of an explicitly documented guarantee under correct usage whose impact is
  limited, for example a documented limit that is enforced late or imprecisely so that resource
  use is disproportionate but still bounded.
- Low: do not use. Anything below medium is, by `SECURITY.md`, a regular bug or hardening
  suggestion rather than a vulnerability.

## Anything to leave alone

Do not report anything `SECURITY.md` lists as out of scope. In particular:

- Crafted, corrupted or truncated index files, whatever the result (exceptions, endless loops,
  excessive allocation, JVM crashes).
- Resource exhaustion from unbounded query, regular expression or analysis input when the caller
  applied no limits.
- Caller-provided file paths, serialized data structures and configuration values.
- Untrusted code running in the same JVM.
- Publicly known CVEs in third-party dependencies.

`SECURITY.md` invites such findings as public GitHub issues from human contributors. The scanner
only reports privately, so it should drop them rather than send them at a lower severity.
