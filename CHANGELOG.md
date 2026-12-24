# Changelog

[Back to the README](README.md)

## 0.1.0

- `Effect` and `AsyncEffect` for cats-effect, ZIO, Kyo, rapid and ox.
- `interruptible` and `blocking` in `AsyncEffect`, for code that blocks a thread.
- `DelegatingEffect`, an instance to extend when a test needs its own clock or its own `sleep`.
- `StreamBridge` for fs2, ZIO Streams, Kyo, rapid and ox flows.
