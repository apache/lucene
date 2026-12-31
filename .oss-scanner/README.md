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

# OSS Scanner configuration

Files used by Anthropic's [OSS Scanner](https://github.com/anthropics/oss-scanner) to build Lucene
and scan it for security vulnerabilities:

- `Dockerfile`: the build environment the scanner runs in,
- `threat_model.md`: scope and severity ratings, on top of the top-level `SECURITY.md`,
- `report_guidelines.md`: how reports should be written,
- `patch_guidelines.md`: how proposed patches should be made.

The enrollment itself (repository, contact address, reported severities, paths to the files above)
lives in the scanner's repository, in
[projects/lucene/project.yaml](https://github.com/anthropics/oss-scanner/blob/main/projects/lucene/project.yaml).
To change it, or to pause or withdraw scanning, open a pull request there.
