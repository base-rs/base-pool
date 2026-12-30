# Releases

## v0.10.0

**Breaking changes**

- base-pool requires base-scheduler 0.10, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.10 with it; base-scheduler 0.10.0's release notes describe its changes. ([#28](https://github.com/base-rs/base-pool/pull/28))

**Changes**

- Require base-scheduler 0.10, which reads and writes datagrams in batches, completes packet reads as closed after a read shutdown, and can keep Native tasks on their workers. ([#28](https://github.com/base-rs/base-pool/pull/28))
- Update serde to 1.0.230, replacing the yanked 1.0.229, and base-project to 0.2.0, bake-cargo to 0.16.0, bake-test to 0.4.3 and bake to 0.30.1. ([#27](https://github.com/base-rs/base-pool/pull/27))
- Publish each release when its pull request merges, using Bake Cargo 0.15.0. ([#26](https://github.com/base-rs/base-pool/pull/26))

## v0.9.0

**Breaking changes**

- base-pool requires base-scheduler 0.9, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.9 with it; base-scheduler 0.9.0's release notes describe its changes. ([#24](https://github.com/base-rs/base-pool/pull/24))

**Changes**

- Require base-scheduler 0.9, whose pools and owned reads hand out base-buffer 0.5's `OwnedBuffer`. ([#24](https://github.com/base-rs/base-pool/pull/24))

## v0.8.0

**Breaking changes**

- base-pool requires base-scheduler 0.8, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.8 with it; base-scheduler 0.8's release notes describe its changes. ([#22](https://github.com/base-rs/base-pool/pull/22))

**Changes**

- Require base-scheduler 0.8, whose owned-I/O traits and pool storage come from base-buffer 0.4. ([#22](https://github.com/base-rs/base-pool/pull/22))

## v0.7.0

**Breaking changes**

- `Options::max_resources`, `Options::max_constructing` and `Options::max_waiters` are now `Options::resource_count_limit`, `Options::construction_count_limit` and `Options::waiter_count_limit`, with the same defaults, 32, 1 and 1024; update struct literals and field reads. ([#20](https://github.com/base-rs/base-pool/pull/20))
- `Admission::max_concurrent` is now `Admission::concurrency_limit`; `Admission::concurrent` keeps its signature. ([#20](https://github.com/base-rs/base-pool/pull/20))
- base-pool now depends on base-scheduler 0.7: its operations take `base_scheduler::Cancellation`, and its `Error` converts from `base_scheduler::Cancelled`, so callers must use base-scheduler 0.7 as well. ([#20](https://github.com/base-rs/base-pool/pull/20))

**Changes**

- Declare Rust 1.88 as the minimum supported version in `rust-version`, the version the Bake development tooling requires: with an older version, Cargo's version-aware resolver selected two `bake` versions for the private task package, which then failed to build.
- Rename the pool's bounds to the measured quantity followed by a limit, and move to base-scheduler 0.7. ([#20](https://github.com/base-rs/base-pool/pull/20))
- Update bake to 0.30 and bake-cargo to 0.14. ([#19](https://github.com/base-rs/base-pool/pull/19))
- Update the task tooling to bake 0.25, bake-cargo 0.13.1, and base-project 0.1.16. ([#18](https://github.com/base-rs/base-pool/pull/18))
- Run tasks with bake::main(), which reports errors through base-console. ([#17](https://github.com/base-rs/base-pool/pull/17))
- Declare Rust 1.88 as the minimum supported version, as the Bake development tooling requires. ([#16](https://github.com/base-rs/base-pool/pull/16))

## v0.6.0

- **Breaking:** Use `base-scheduler 0.6`. Pool operations take its `Cancellation`, so callers must use the same scheduler version; pool behavior and admission accounting are unchanged, and Rust 1.87 remains the minimum.

## v0.5.0

- **Breaking:** Use `base-scheduler 0.5`. Pool operations take its `Cancellation`, so callers must use the same scheduler version; pool behavior and admission accounting are unchanged, and Rust 1.87 remains the minimum.

## v0.4.0

- **Breaking:** Use `base-scheduler 0.4`. Pool operations take its `Cancellation`, so callers must use the same scheduler version; pool behavior and admission accounting are unchanged.

## v0.3.0

- Use `base-scheduler 0.3`. Pool operations take its `Cancellation`, so callers must use the same scheduler version; pool behavior and admission accounting are unchanged.

- Wake retirement waiters only for cleanup work: a resource entering or re-entering the retirement queue, shutdown, aborted construction, or an acknowledged retirement. Normal reservation, activation, release and capacity updates no longer wake them, and successful multiplex activation no longer notifies other observers.

- Acquire an available resource without registering a listener when no waiter is queued, and select the earliest available registration without rescanning slots known to be unavailable. FIFO admission and selection order are unchanged. In the HTTP client benchmark at 32 concurrent requests, user instructions per response fall by about 3%.

## v0.2.0

- Use `base-scheduler 0.2` and require Rust 1.87. Pool acquisition and retirement share the corrected scheduler interface's cancellation type; pool behavior and admission accounting are unchanged.

## v0.1.0

Initial release of the runtime-independent resource pools. Requires Rust 1.85 or later. The API is experimental; HTTP client integration and pool performance measurements remain follow-up work.

- Provide distinct `SingleplexPool` exclusive leases and `MultiplexPool` shared-use reservations, with a common `Pool` interface.
- Bound total resources, concurrent construction and queued waiters. Reserve resource capacity before asynchronous construction and retain it through explicit retirement.
- Support FIFO admission, cancellation, capacity updates, reservation revalidation and consumable opening credit independently of concurrent-use limits.
- Retain abandoned active-use charges until the resource driver acknowledges cleanup. Requeue unfinished cleanup and retirement obligations.
- Expose explicit pruning, admission closure, retirement and shutdown waits. Spawn no tasks and retain no scheduler instance.
- Depend on the published `base-scheduler` interface and preserve the upstream MIT license and contributor notices from the `async-pool` adaptation.
