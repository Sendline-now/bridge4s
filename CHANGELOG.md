# Changelog

[Back to the README](README.md)

## 1.0.2

- ZIO 2.2.0. Some of its operators behave differently from 2.1: see its
  [release notes](https://github.com/zio/zio/releases/tag/v2.2.0).

## 1.0.1

- `startDetached` starts a fiber that outlives its caller. It is the same as `start` on every runtime but `ox`, where a
  fiber otherwise ends with the scope that started it.

## 1.0.0

- `Effect` and `AsyncEffect` for cats-effect, ZIO, Kyo, rapid and ox.
- `timeout`, `timeoutTo` and `recoverWith`, and `bridge4s.syntax` with `map` and `flatMap` for a `for` over any `F`.
- `interruptible` and `blocking` in `AsyncEffect`, for code that blocks a thread.
- `DelegatingEffect`, an instance to extend when a test needs its own clock or its own `sleep`.
- `StreamBridge` for fs2, ZIO Streams, Kyo, rapid and ox flows.
- One suite of tests that every runtime passes. [DESIGN.md](DESIGN.md) lists the promises.
