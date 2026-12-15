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

# How we would like patches made

## Size and scope of a fix

- As narrow as possible: fix the reported problem, no refactoring and no unrelated cleanups.
- Do not slow down hot paths (index reading, scoring, postings and doc values decoding). A check
  on a hot path needs a reason why it is free or unavoidable.
- Keep the public API backward compatible: add or deprecate, do not change signatures.

## Code style

- Java 25, formatted with `./gradlew tidy` (google-java-format).
- Few comments: only where the code is not obvious.
- New files carry the ASF license header.

## Tests

- Add a regression test extending `LuceneTestCase` to the nearest existing test class in the
  affected module's `src/test`.

## Branch and commit message

- Against `main`. Do not add a `CHANGES.txt` entry; the committer who applies the fix will.
