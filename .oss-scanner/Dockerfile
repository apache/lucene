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

# Build environment for Anthropic's OSS Scanner (https://github.com/anthropics/oss-scanner).
#
# The scanner builds this file with the Lucene checkout as the build context. The network is
# available while the image builds and is removed for the scan, so everything a later offline
# build or test run needs has to be fetched here.

# Lucene's build requires exactly the Java version in gradle/libs.versions.toml (minJava).
FROM eclipse-temurin:25-jdk-noble

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

# scanner contract: the checkout lives inside the image, at /src
COPY . /src
WORKDIR /src

# Compile every module's main and test source sets and build the JARs. This downloads the Gradle
# distribution and all external dependencies. 'assemble' is avoided on purpose: it renders the
# entire site javadoc, which the scan does not need.
RUN ./gradlew --no-daemon --console=plain jar testClasses

# Run one quick test while the network is up, so that anything only the test tasks resolve is
# cached in the image. A failing test does not abort the build.
RUN ./gradlew --no-daemon --console=plain :lucene:core:test --tests "TestVersion" \
    || echo "WARNING: the warm-up test reported failures"

# The first gradlew run generates gradle.properties sized for the build machine. The scan runs
# on a much smaller machine (2 CPUs, 8 GB), so size workers and test JVMs for that instead.
RUN sed -i \
      -e 's/^org\.gradle\.workers\.max=.*/org.gradle.workers.max=2/' \
      -e 's/^tests\.jvms=.*/tests.jvms=2/' \
      gradle.properties

# The scan has no network. This init script makes every later build offline, so that a forgotten
# --offline cannot stall on a repository lookup.
RUN mkdir -p /root/.gradle/init.d \
    && echo 'gradle.startParameter.offline = true' > /root/.gradle/init.d/offline.gradle

# Show that a test runs with what the image holds.
RUN ./gradlew --no-daemon --console=plain :lucene:core:test --tests "TestVersion" \
    || echo "WARNING: the offline test run reported failures"
