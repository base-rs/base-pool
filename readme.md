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

Prepare a release with `cargo bake cargo:release:patch` (or `minor`, `major`, or `bump --version X.Y.Z`) from a clean checkout of `main`; it bumps the version, commits, validates the candidate, and opens the pull request. Merging the pull request releases it: GitHub Actions publishes the packages, tags the commit, and creates the matching GitHub Release from `releases.md`. Follow the shared [Releasing skill](https://github.com/base-rs/base-project/blob/main/context/releasing.md) for the standard process.

## Releases

<!-- bake-readme:releases:start -->

See [releases.md](releases.md) for the full release history.

### v0.10.0

**Breaking changes**

- base-pool requires base-scheduler 0.10, whose types its interfaces take, such as `Cancellation`, so a crate using base-scheduler directly moves to 0.10 with it; base-scheduler 0.10.0's release notes describe its changes. ([#28](https://github.com/base-rs/base-pool/pull/28))

**Changes**

- Require base-scheduler 0.10, which reads and writes datagrams in batches, completes packet reads as closed after a read shutdown, and can keep Native tasks on their workers. ([#28](https://github.com/base-rs/base-pool/pull/28))
- Update serde to 1.0.230, replacing the yanked 1.0.229, and base-project to 0.2.0, bake-cargo to 0.16.0, bake-test to 0.4.3 and bake to 0.30.1. ([#27](https://github.com/base-rs/base-pool/pull/27))
- Publish each release when its pull request merges, using Bake Cargo 0.15.0. ([#26](https://github.com/base-rs/base-pool/pull/26))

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

<!-- bake-readme:releases:end -->

## See Also

- [base-scheduler](https://github.com/base-rs/base-scheduler) supplies the cancellation interface that pool operations use.

## Contributing

Please open an issue or pull request on [GitHub](https://github.com/base-rs/base-pool).
