# Compatibility

[Back to the README](README.md) · [Contributing](CONTRIBUTING.md)

## Scala and Java

The modules are built with Scala 3.9.0. Building the complete tree requires JDK 25 and `sbt 2.1.4`.

| Modules | Bytecode | Tested on |
| --- | --- | --- |
| `cats`, `fs2`, `zio`, `zio-streams`, `rapid`, and `core` through them | 17 | 17, 21, 25 |
| `ox` | 21 | 21, 25 |
| `kyo` | 17, but Kyo itself needs 25 | 25 |

## Dependencies for 0.1.0

| Module | Version in this build |
| --- | --- |
| `bridge4s-core` | none |
| `bridge4s-cats` | `cats-effect-kernel` 3.7.2 |
| `bridge4s-fs2` | `fs2-core` 3.16.0 |
| `bridge4s-zio` | `zio` 2.1.28 |
| `bridge4s-zio-streams` | `zio-streams` 2.1.28 |
| `bridge4s-kyo` | `kyo-core` 1.0.0-RC7 |
| `bridge4s-rapid` | `rapid-core` 2.10.0 |
| `bridge4s-ox` | `ox` core 1.1.3 |

## Compatibility policy

Artifacts use `early-semver`: during `0.x` a minor release may change the public API, a patch release may not. From
0.1.1 on MiMa checks each patch release against the first one. `bridge4s-kyo` is excluded while Kyo is a release
candidate.

A new operation in `Effect` or `AsyncEffect` gets a default implementation where one is possible, so that instances
written outside this repository keep compiling.

The package `bridge4s.internal` is shared by the modules of this repository. It is public only so that MiMa checks it:
a `bridge4s-cats` must keep working with a newer patch of `bridge4s-core`. Do not use it. A minor release may change it
without a note in the changelog.
