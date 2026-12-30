# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

Modules and imports are in the [README](../README.md#choose-a-runtime). This page has what differs between runtimes.

## cats-effect

No differences from the guides.

## ZIO

* `handleErrorWith` and `attempt` handle failures, not defects. `attemptAll` returns both. Use it where a loop must survive
  the code of others. On the other runtimes it equals `attempt`.
* An `InterruptedException` thrown inside `interruptible` cancels the fiber.

## Kyo

* The type of an effect is `bridge4s.KIO`.
* After `take` the result can arrive just before the source is closed.
* Blocking calls run on a pool of daemon threads, which grows with the number of calls. So they do on `rapid` with Java 17.

## rapid

* An `InterruptedException` counts as a cancellation, whoever threw it. Do not use one to report a failure.
* Finalizers, acquisitions and `uncancelable` run on another thread, so a `ThreadLocal` is empty there.
* On Java 17 a wait for a `CompletableFuture` can end up to 50 ms late, and a fiber canceled inside `uncancelable` goes on
  until its next sleep, wait or loop step. On Java 21 neither happens.
* Its streams have [limits of their own](streams.md#streams-of-rapid).

## ox

`Direct[A]` is plain code that needs an `Ox` scope, so there is no effect value: passing it to `map` runs it.

* Loop with `tailRecM`, `foreach` or `forever`, not with recursion.
* A fiber ends with the scope that started it. One from `startDetached` has a scope of its own and runs until it is done or
  canceled. It does not see fork locals. Run a `DirectFlow` inside the scope it was made in.
* `break` and `.ok()` leave a block with an exception. `attempt` and `handleErrorWith` catch it, and a finalizer sees
  `ExitCase.Errored`.
* An `InterruptedException` counts as a cancellation, as on `rapid`.
* Finalizers, acquisitions and `uncancelable` run on another virtual thread, which costs about 8 µs. A `ThreadLocal` is
  empty there, and a lock belongs to the thread that took it. Fork locals are passed on.
* With `-Wvalue-discard`, drop a `Direct[A]` with `val _ =`. A `: Unit` does not silence the warning.

## Fatal errors

An `OutOfMemoryError`, a `LinkageError` or any other error that `NonFatal` does not match is left to the runtime. Finalizers
may not run.
