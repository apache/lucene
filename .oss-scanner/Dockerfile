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
# Lucene checkout as the build context, network is
# available while the image builds and is removed for the scan.

FROM ubuntu:latest

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

# Install the JDK version that the checkout requires (minJava in the version catalog). Only the
# catalog is copied at this point so that other source changes don't invalidate this layer.
COPY gradle/libs.versions.toml /tmp/libs.versions.toml
RUN MIN_JAVA="$(sed -n 's/^minJava *= *"\([0-9]*\)".*/\1/p' /tmp/libs.versions.toml)" \
    && apt-get update \
    && apt-get install -y --no-install-recommends "openjdk-${MIN_JAVA:?}-jdk-headless" \
    && rm -rf /var/lib/apt/lists/* /tmp/libs.versions.toml

# scanner contract: the checkout lives inside the image, at /src
COPY . /src
WORKDIR /src

# Basic assembly and one quick test while the network is up.
# This should cache dependencies.
RUN ./gradlew --no-daemon --console=plain tidy jar testClasses :lucene:core:test --tests "TestVersion"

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

# Verify that a test runs offline with what the image holds; fail the image build if it doesn't.
RUN ./gradlew --no-daemon --console=plain :lucene:core:test --tests "TestVersion"
