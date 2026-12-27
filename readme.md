# `base-pool`

Explicit singleplex and multiplex resource pools for Base, adapted from Socketry's `async-pool`. Pools manage resource admission, construction reservations and retirement without spawning tasks or depending on a concrete runtime.

## Usage

Add the crate to your project:

```sh
cargo add base-pool
```

A `SingleplexPool` hands out exclusive leases. Acquisition either returns an existing resource or a build permit that reserves capacity before you construct one:

```rust
use base_pool::{Acquisition, Options, SingleplexPool};
use base_scheduler::Cancellation;

fn main() -> Result<(), base_pool::Error> {
    futures_lite::future::block_on(async {
        let pool = SingleplexPool::new(Options { resource_count_limit: 1, ..Options::default() })?;
        let cancellation = Cancellation::never();
        let mut resource = loop {
            match pool.acquire_or_reserve(&cancellation).await? {
                Acquisition::Existing(lease) => break lease,
                Acquisition::Build(build) => {
                    // Construct the real resource and install its driver here.
                    build.commit(String::from("hello"))?;
                }
            }
        };
        resource.push('!');
        assert_eq!(&*resource, "hello!");
        resource.release();

        pool.begin_close();
        while let Some(retired) = pool.next_retirement(&cancellation).await? {
            // Await resource-specific cleanup here, then acknowledge it.
            retired.complete();
        }
        pool.wait_closed(&cancellation).await
    })
}
```

A `MultiplexPool` shares one resource handle between concurrent uses with separately tracked admission. See the [API documentation](https://docs.rs/base-pool) for the multiplex contract, lifecycle and maintenance, and the [port notes](design/port.md) for design decisions.

## Releasing

Prepare a release with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`), which bumps the version, commits it with a `Release: vVERSION` trailer, validates it and opens the release pull request. After review and merge, GitHub Actions publishes the release when the configured `crates-io` environment approves it, then creates or updates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

### v0.9.0

**Breaking changes**

- base-pool requires base-scheduler 0.9, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.9 with it; base-scheduler 0.9.0's release notes describe its changes. ([#24](https://github.com/base-rs/base-pool/pull/24))

**Changes**

- Require base-scheduler 0.9, whose pools and owned reads hand out base-buffer 0.5's `OwnedBuffer`. ([#24](https://github.com/base-rs/base-pool/pull/24))

### v0.8.0

**Breaking changes**

- base-pool requires base-scheduler 0.8, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.8 with it; base-scheduler 0.8's release notes describe its changes. ([#22](https://github.com/base-rs/base-pool/pull/22))

**Changes**

- Require base-scheduler 0.8, whose owned-I/O traits and pool storage come from base-buffer 0.4. ([#22](https://github.com/base-rs/base-pool/pull/22))

### v0.7.0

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

<!-- bake-readme:releases:end -->

## See Also

- [base-scheduler](https://github.com/base-rs/base-scheduler) supplies the cancellation interface that pool operations use.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-pool).
