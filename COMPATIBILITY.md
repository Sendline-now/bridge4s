# Compatibility

[Back to the README](README.md) · [Contributing](CONTRIBUTING.md)

## Scala and Java

The modules are built with Scala 3.9.0. Building the complete tree requires JDK 25 and `sbt 2.1.4`.

| Modules | Bytecode | Tested on |
| --- | --- | --- |
| `cats`, `fs2`, `zio`, `zio-streams`, `rapid`, and `core` through them | 17 | 17, 21, 25 |
| `ox` | 21 | 21, 25 |
| `kyo` | 17, but Kyo itself needs 25 | 25 |

## Dependencies for 1.0.1

These are the lowest versions an application gets, since the modules bring them. A newer one of the application wins.

| Module | Version |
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

Artifacts use `early-semver`: a minor or a patch release keeps the public API, only a major one may change it. From
1.0.1 on MiMa checks each release against the ones before it. `bridge4s-kyo` is excluded while Kyo is a release
candidate: a new version of Kyo may change it in a minor release. Its version scheme is `pvp`, so sbt reports an
application that mixes 1.0 and 1.1 of it.

A new operation in `Effect`, `AsyncEffect`, `StreamBridge` or `Fiber` gets a default implementation, so that instances
written outside this repository keep compiling. One that cannot have a default waits for a major release.

The package `bridge4s.internal` is shared by the modules of this repository. It is public only so that MiMa checks it:
a `bridge4s-cats` must keep working with a newer minor release of `bridge4s-core`. Do not use it: what is added to it
gets no note in the changelog.
