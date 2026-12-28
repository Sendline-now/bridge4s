# Contributing

[Back to the README](README.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md)

Include a small reproducer for a bug and a test that fails before the fix. For a public API change, explain its effect
on existing callers.

## Build

Use JDK 25 and `sbt 2.1.4`.

- Compile with `sbt "Test/compile"`.
- Test with `sbt "testOnly *"`. This includes the check that each code block of the README is a compiled example.
- Format with `sbt "scalafmtAll; scalafmtSbt"`.
- Measure a change with `sbt "benchmarks/Jmh/run RuntimeBenchmark.guarantees -p runtime=kyo,kyo-native"`. Each runtime has a
  `-native` twin, made of its own combinators without the promises of `behavior/`. The distance between the two is the cost of runtime4s.
- Check the next Scala release with
  `sbt 'set every scalaVersion := Dependencies.Versions.scala3Next; set every sourceLevel := "future"; Test/compile'`.
- Run `sbt mimaReportBinaryIssues` and `sbt checkVulnerabilities`. The latter queries OSV for external dependencies.
- Set `RUNTIME4S_TEST_JAVA_HOME` to run the tests on an older JVM. The build reads it when it loads, so run
  `sbt shutdown` before you change it. See [compatibility](COMPATIBILITY.md) for the modules each JVM can run.

## Behavior

A promise in [DESIGN.md](DESIGN.md) has a case in `behavior/`, and every runtime runs that suite. A change of behavior
starts there. When a runtime cannot keep a promise, the suite and DESIGN.md both say so.

## Layout

The interfaces are in `core/`, the runtimes in `runtime/`, the streams that need a dependency of their own in
`streams/`. `behavior/` and `examples/` are not published. The core has no dependencies.
