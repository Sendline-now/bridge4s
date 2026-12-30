# Contributing

[Back to the README](README.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md)

Include a small reproducer for a bug and a test that fails before the fix. For a public API change, explain its effect
on existing callers.

## Build

Use JDK 25 and `sbt 2.1.4`.

- Compile with `sbt "Test/compile"`.
- Test with `sbt "testOnly *"`. This includes the check that each code block of the README and the guides is a compiled example.
- Format with `sbt "scalafmtAll; scalafmtSbt"`.
- Measure a change with `sbt "benchmarks/Jmh/run RuntimeBenchmark.guarantees -p runtime=kyo,kyo-native"`. Each runtime has a
  `-native` twin with some operations replaced by its own, without the promises of `behavior/`. For those the distance between
  the two is the cost of bridge4s: finalizers and brackets on every runtime, futures on cats-effect, ZIO and Kyo, `map`,
  `flatMap` and `handleErrorWith` on ZIO and Kyo, `uncancelable` on Kyo and ox. In the other rows, `chunks` and `loop` among
  them, both columns run bridge4s. `Stack.scala` has the list.
- Check the next Scala release with
  `sbt 'set every scalaVersion := Dependencies.Versions.scala3Next; set every sourceLevel := "future"; Test/compile'`.
- Run `sbt mimaReportBinaryIssues` and `sbt checkVulnerabilities`. The latter queries OSV for external dependencies.
- Tests run in a JVM of their own with a stack of 1 MB, so a loop that grows the stack fails. Try a change of a runtime on
  one processor too: `sbt shutdown`, then `taskset -c 0 sbt "testOnly *"`.
- Set `BRIDGE4S_TEST_JAVA_HOME` to run the tests on an older JVM. The build reads it when it loads, so run
  `sbt shutdown` before you change it. See [compatibility](COMPATIBILITY.md) for the modules each JVM can run.

## Behavior

A promise in [DESIGN.md](DESIGN.md) has a case in `behavior/`, and every runtime runs that suite. A change of behavior
starts there. When a runtime cannot keep a promise, the suite and [Runtimes](docs/runtimes.md) both say so.

Instances in the traits, such as `CatsInstances`, stay methods or references to an object. Libraries extend these traits, and
a given that adds a field to one breaks them when they are linked.

## Layout

The interfaces are in `core/`, the runtimes in `runtime/`, the streams that need a dependency of their own in
`streams/`. `behavior/` and `examples/` are not published. The core has no dependencies.
