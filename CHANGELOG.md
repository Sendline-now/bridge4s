# Changelog

[Back to the README](README.md)

## 1.0.0

- `Effect` and `AsyncEffect` for cats-effect, ZIO, Kyo, rapid and ox.
- `timeout`, `timeoutTo` and `recoverWith`, and `bridge4s.syntax` with `map` and `flatMap` for a `for` over any `F`.
- `interruptible` and `blocking` in `AsyncEffect`, for code that blocks a thread.
- `DelegatingEffect`, an instance to extend when a test needs its own clock or its own `sleep`.
- `StreamBridge` for fs2, ZIO Streams, Kyo, rapid and ox flows.
- One suite of tests that every runtime passes. [DESIGN.md](DESIGN.md) lists what it promises.
