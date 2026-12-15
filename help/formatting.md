# Code formatting

Starting with (LUCENE-9564) Java code is enforced to comply with google-java-format conventions. In theory, you
shouldn't worry about what the convention actually looks like - write the code in any way you like and then run:

```bash
./gradlew tidy
```

prior to running your regular precommit checks. This will reformat your code so that it complies with the convention
and passes gradle `check` task.

IMPORTANT: wildcard imports are banned but google java format doesn't detect or fix this. There is a check for wildcard
imports implemented as a precommit check: you can run it via `uvx prek`. See `precommit.md` help file for detailed
instructions.

IMPORTANT: There is *no* way to mark sections of the code as excluded from formatting. This is by design and cannot be
altered. In the vast majority of cases the formatter will do a great job of cleaning up the code. Occasionally you may
want to rewrite the code (introduce a local variable or reshape code paths) so that it's easier to read after automatic
formatting.

## Other file formatting

CI is configured to run additional linting using eclint (<https://gitlab.com/greut/eclint>). This tool is optional. If
you'd like to run it locally on gradle's `check` task, install eclint locally and add this build option to
`build-options.local.properties`:

```properties
lucene.tool.eclint=eclint
```

A side effect of enabling eclint is that the `tidy` task will also attempt to fix offending eclint violations (if
possible).

## Gradle scripts

Groovy and gradle code is also automatically formatted (and linted) using groovyfmt
(<https://github.com/costajohnt/groovyfmt>) and this formatting is enforced by gradle's `check` task. The `tidy` task
reformats these scripts in place. Formatting options are configured in `.groovyfmt.toml`, at the root of the repository.

The build downloads a native groovyfmt binary from the project's GitHub releases on first use and caches it under
gradle's user home (`groovyfmt/`). Lint violations are reported by the `groovyfmtLint` task. The `tidy` task corrects those
violations that can be fixed automatically (`groovyfmtLintFix`) and fails if any remain: these have to be corrected
manually. On platforms groovyfmt has no binaries for (anything other than Linux and macOS on x86_64 or arm64 and
Windows on x86_64), these tasks are skipped with a warning.
