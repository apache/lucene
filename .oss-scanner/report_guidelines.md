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

# How we would like reports written

## Layout and length

- Under one page, plain text, in this order: Summary, Why this is in scope, Affected modules and
  versions, Reproduction, Suggested fix.

## What every report should state

- The public Lucene API that reaches the faulty code, and the documented guarantee it breaks, with
  a pointer to the javadoc or documentation that makes that guarantee.
- Which limits recommended by the documentation were in place when it was reproduced.
- How it relates to the scope in `SECURITY.md`: one or two sentences on why none of the
  out-of-scope categories there applies.
- The reproducer as a self-contained test, with the Gradle command line and the seed used.

## Style

- One root cause per report. Start the title with the module name, for example "core: ...".
- No severity inflation: say plainly when the impact is an exception or a denial of service.
