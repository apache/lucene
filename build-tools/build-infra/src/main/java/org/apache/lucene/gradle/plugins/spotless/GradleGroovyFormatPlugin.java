/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.lucene.gradle.plugins.spotless;

import io.github.costajohnt.groovyfmt.GroovyfmtPlugin;
import io.github.costajohnt.groovyfmt.GroovyfmtTask;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.lucene.gradle.plugins.LuceneGradlePlugin;
import org.gradle.api.Project;

/**
 * This adds automatic gradle/groovy code formatting and format compliance checks (using <a
 * href="https://github.com/costajohnt/groovyfmt">groovyfmt</a>). Formatting options and the set of
 * excluded files are configured in {@code .groovyfmt.toml}, at the root of the repository.
 */
public class GradleGroovyFormatPlugin extends LuceneGradlePlugin {
  @Override
  public void apply(Project project) {
    applicableToRootProjectOnly(project);

    // This registers groovyfmtCheck, groovyfmtLint and groovyfmtFormat and
    // attaches the first two to 'check'.
    project.getPlugins().apply(GroovyfmtPlugin.class);

    // Add a task applying automatic corrections to those lint violations that can
    // be corrected. The task fails if any violations remain.
    var tasks = project.getTasks();
    var lintFixTask =
        tasks.register(
            "groovyfmtLintFix",
            GroovyfmtTask.class,
            task -> {
              task.setGroup("formatting");
              task.setDescription(
                  "Fixes groovyfmt lint violations that can be fixed automatically and"
                      + " fails if any violations remain.");
              task.getMode().set("lint");
              task.getArgs().add("--fix");
            });

    // lint fixes first, then formatting, then any validation tasks.
    tasks.named("groovyfmtFormat").configure(task -> task.mustRunAfter(lintFixTask));
    for (String name : List.of("groovyfmtCheck", "groovyfmtLint")) {
      tasks.named(name).configure(task -> task.mustRunAfter(lintFixTask));
    }

    tasks.named("tidy").configure(task -> task.dependsOn(lintFixTask, ":groovyfmtFormat"));

    // groovyfmt is a native binary, only available for certain platforms. Skip
    // groovyfmt tasks elsewhere (with a warning).
    var providers = project.getProviders();
    String osName = providers.systemProperty("os.name").get();
    String osArch = providers.systemProperty("os.arch").get();
    if (!isSupportedPlatform(osName, osArch)) {
      tasks
          .withType(GroovyfmtTask.class)
          .configureEach(task ->
              task.onlyIf(
                  "groovyfmt is available for this platform",
                  t -> {
                    t.getLogger()
                        .warn(
                            "WARNING: groovyfmt is not available for this platform ({}, {}),"
                                + " skipping gradle/groovy script formatting task {}. CI checks"
                                + " may not pass if you have formatting differences.",
                            osName,
                            osArch,
                            t.getPath());
                    return false;
                  }));
    }
  }

  /** This mirrors the set of platforms groovyfmt publishes its binaries for. */
  static boolean isSupportedPlatform(String osName, String osArch) {
    String os = osName.toLowerCase(Locale.ROOT);
    String arch = osArch.toLowerCase(Locale.ROOT);
    boolean x64 = Set.of("x86_64", "amd64").contains(arch);
    boolean arm64 = Set.of("aarch64", "arm64").contains(arch);
    if (os.equals("linux") || os.startsWith("mac")) {
      return x64 || arm64;
    }
    return os.startsWith("windows") && x64;
  }
}
