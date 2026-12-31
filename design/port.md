# Async Pool adaptation

Updated 2026-10-26. Native Rust implementation informed by `socketry/async-pool` revision [`ce077a745b4436e9f8474fd4554ab7d405eebc37`](https://github.com/socketry/async-pool/tree/ce077a745b4436e9f8474fd4554ab7d405eebc37). Reviewed `lib/async/pool/controller.rb`, `resource.rb`, and controller/multiplex/failure/retire-race tests. No upstream code was copied, so [license.md](../license.md) credits only this repository's contributors. This is a semantic adaptation, not a direct translation of Ruby task machinery. The upstream Ruby tests were inspected, not executed.

## Separate contracts

`SingleplexPool` transfers exclusive resource ownership into a non-cloneable lease. Its slot stores an optional idle resource and a draining flag. It does not require `Sync` or model stream reservations. Explicit release certifies clean reuse; unfinished drop retires the registration. An external driver can invalidate an active registration without taking the resource away from its owner.

`MultiplexPool` shares an immutable resource handle and tracks unopened reservations separately from active uses. The protocol owner activates at its opening boundary and revalidates current admission. Limit reductions and retirement can reject an unopened reservation without declaring an operation processed. Uses transfer into exchange state and remain charged through half closure or abandonment. Abandoned-use cleanup is retrieved by the resource driver and explicitly acknowledged. No pool callback opens protocol streams or acquires a mutex for the application resource.

A common `Pool` trait exposes acquisition, statistics and admission closure with distinct associated permit types. Private machinery shares FIFO waiters, construction accounting and retirement. This keeps common lifecycle behavior without treating every resource as a connection with an integer concurrency property.

Concurrent occupancy and consumable opening credit are distinct. The latter is decremented on activation and replenished only by an external update. This permits future QUIC integration to publish actual remaining opening credit. The pool does not interpret HTTP settings, GOAWAY, QUIC stream identifiers or peer acceptance. The initial API has per-pool bounds; a shared budget across typed pools remains future work.

## Gardener decision

The Ruby gardener is started when construction begins, invokes the optional policy and waits for pool notifications. Its cleanup closes the pool. It therefore supplies a scope/lifetime boundary even without a pruning policy. It is not intrinsically a periodic idle-expiry mechanism.

Base keeps its policy and lifetime responsibilities explicit:

- Admission closure and waiters are pool state.
- `prune(retain)` selects unused resources synchronously.
- Retirement transfers the resource into a cleanup queue.
- An owning operation consumes cleanup work, awaits resource-specific retirement and acknowledges completion.
- A client/server scope owns and joins that operation and all active exchanges.

No task starts implicitly on construction. Time-based eviction still needs a timer even when no acquire/release occurs; opportunistic pruning alone cannot provide it. Add that timer as an explicitly owned maintenance future when an idle/lifetime policy is implemented, using a supplied `Clock` domain. The protocol's connection reader remains a separate responsibility.

## Accounting and ownership

Construction is reserved before invoking a factory, with separate hard limits for total resources and concurrent constructors. `building + live + retiring` never exceeds the configured resource limit. A successful commit publishes a registration; the constructor then acquires a use through the same FIFO interface as other callers. A late commit after admission closure enters retirement. Factories remain outside the pool and retain their permits through construction cancellation and I/O cleanup.

Draining registrations reject new uses while retaining all existing accounting. Once their final use terminates, they move to retirement. Resource capacity remains charged while cleanup is queued or in progress. A dropped cleanup handle requeues the same obligation rather than asserting that I/O retired. Explicit completion destroys the resource before freeing capacity. Final destruction when all owners disappear cannot substitute for a supervised asynchronous shutdown.

No user factory, asynchronous wait or resource destructor runs under the pool-state mutex. Notifications occur after pool-state mutation. The retirement queue stores raw resources and IDs, not handles retaining the core, avoiding an internal ownership cycle. Registration control handles are weak; late notifications cannot affect replacement registrations because IDs are never recycled. Resource handles supplied by applications can still create cycles of their own and must follow ordinary ownership rules.

Acquire waiters are bounded and FIFO by admission opportunity. Notification is registered before condition rechecks; cancelled or dropped waiters withdraw their position and wake successors. Resource selection is stable registration order, packing existing capacity before construction. This differs deliberately from Ruby's available-set reinsertion ordering.

## HTTP integration and remaining work

The HTTP client is intended to use `MultiplexPool` for negotiated connections, including HTTP/1 with capacity one. Its active use belongs to exchange completion through request transmission and response consumption. Returning response metadata or even response EOF does not imply that an active upload finished. A pooled admission handle can remain separate from its scheduler-bound connection driver. `SingleplexPool` remains available for general exclusively leased resources.

For HTTP/2, reservation activation occurs at the connection driver's stream-opening boundary. The active use belongs to exchange state, with cleanup on reset/failure or completion of both directions. The background frame reader supplies input queues independently. GOAWAY disables new reservations while accepted streams drain.

These interfaces are implemented and tested independently of HTTP; the high-level client has not been implemented or integrated. Client-owned construction, driver registration, protocol validation, health probes and retry/timeout policy remain consumer work. A construction reservation can cover dialing and ALPN selection before committing the negotiated connection and its admission to the same multiplex pool. Shared budgets across distinct pools and automatic factories remain separate generic future work.

## Validation

Tests cover exclusive ownership of resources that are not `Sync`, borrowed resources, identity, construction failures and bounds, FIFO/cancelled/dropped waiters, shutdown racing commit, explicit pruning, retirement/release ordering, deferred cleanup and requeued acknowledgments. Multiplex cases cover concurrent uses, admission reductions at activation, availability updates without release, consumable opening credit, active abandonment, cleanup retry and draining. Independent-thread stress exercises hard limits and exclusive/concurrent use accounting.

A real TCP test performs two exchanges over one pooled socket and verifies that replacement construction remains blocked through resource closure until retirement acknowledgment. It does not claim HTTP client integration, alternative runtime conformance or performance results.

Validation on 2026-10-26: all 28 tests (25 pool behavior tests, one TCP test and two doctests) pass on the current toolchain and Rust 1.85.1. `cargo clippy --locked --all-targets -- -D warnings`, rustdoc with warnings denied, and `cargo fmt --check` pass. Local Markdown link targets across the pool and HTTP prototype packages were also checked.

## Admission and maintenance cost (2026-10-29)

The HTTP client now integrates the released multiplex contract, including capacity-one HTTP/1 connections. Its normal cycle must leave cleanup idle: reserving or completing a reusable use does not create retirement work. A separate retirement event wakes cleanup when a resource enters or re-enters its queue, shutdown starts, construction aborts, or retirement is acknowledged. Admission and abandoned-use observers retain the original shared event. Every retirement wait registers before checking both the queue and final closure; shutdown can still finish with no resources or after the last constructor is dropped.

An immediate acquisition with no queued waiters does not notify other observers: it only consumes capacity. Successful activation changes Reserved to Active in place and does not notify, since it creates neither capacity nor cleanup work. Rejection still removes the reservation and notifies; FIFO handoff after a queued acquisition also still notifies successors. Concurrent capacity and consumable opening credit keep their existing accounting. Rust's B-tree retains its empty root leaf in the capacity-one cycle, so this change saves operations rather than allocation calls.

Wake-count regressions verify that normal reservation, activation, release and capacity updates leave a retirement waiter asleep. They also verify actual wakes for queued cleanup, dropped cleanup requeue, final acknowledgment, empty shutdown and the last abandoned construction. Existing concurrent admission, cancellation, late commit and cleanup tests remain applicable. This changes private scheduling mechanics without changing pool interfaces or ownership obligations.

## Uncontended acquisition (2026-10-30)

An acquisition first checks cancellation and, under the state lock, takes an available resource or a construction reservation when no waiter is queued. Only an acquisition that cannot proceed registers a listener and joins the FIFO queue, so queued waiters still cannot be bypassed. Selection keeps stable registration order: the state records an identifier below which no slot is available. Commits, use and lease returns, rejected or dropped reservations and admission updates lower it to the affected identifier; a successful selection raises it to the chosen slot, and a failed search raises it past every registration. Draining, pruning and closure only reduce availability. Multiplex use stages are a list kept sorted by allocation order, which retains its storage across uses.

On Linux with the HTTP client benchmark at 32 concurrent HTTP/1 requests over TCP, user instructions per response fall from 19,479 to 18,907 and L1 data-cache misses from 586 to 562. Cycles and throughput move by about 1%, within run-to-run variation. The isolated capacity-one pool cycle falls from 2,555 to 2,106 instructions with the listener change alone. A synchronous `try_acquire` for established resources saved a further 245 instructions per response without reducing cycles or raising throughput, so it was not retained.

## Multiplex use storage (2026-12-31)

Finding or ending a resource's oldest or newest use neither searches nor shifts its other uses. Multiplex use stages are a ring: uses mostly end in the order they began, so ending the oldest pops it, and ending another shifts the shorter side rather than every later use. A use sought is most often at an end: a resource's only use, the oldest ending, or the newest becoming active. Lookup checks both ends before searching, and removal at an end pops it. The use stages were previously a vector. With an unpublished HTTP/2 client harness built on base-http cd5b41a9, with 128 or 1,024 requests in flight over connections of 100 streams, removing a use shifted about 1,000 bytes per request on average, and at most 1,584 bytes (99 uses) in one removal. The ring shifts none when a use ends at either end, and otherwise only the shorter side.

Callgrind counted instructions per use with the program below, built in release mode with rustc 1.100.1 on x86-64 Linux against each variant: the vector at fcbedb7, the kept ring as committed here, and the other rows as uncommitted patches on one or the other. Each figure is the difference between 2,000 and 12,000 uses, divided by 10,000. `one` runs one use at a time on a resource of capacity one, as an HTTP/1 connection does. `hundred` opens 100 uses on a resource of capacity 100 and completes them in the order they began.

| Use stages | `one` | `hundred` |
|---|---|---|
| Vector (before) | 996 | 1,171 |
| Ring, searched | 1,107 | 1,175 |
| Ring, ends checked first (kept) | 1,050 | 1,010 |
| Ring, ends checked first, lookup and removal marked `#[inline]` | 1,076 | 1,046 |
| Vector, ends checked first | 1,010 | 1,053 |

The kept ring costs one use at a time 54 instructions more than the vector, about 0.3% of the 18,907 per HTTP/1 response above, and saves 161 per use, 14%, at 100 in flight. Callgrind also counted the HTTP/2 harness above, rebuilt on base-http 1fdfbdaa, at 128 requests in flight: 21,110 instructions per request with the kept ring in each of three rounds, against 21,227 to 21,269 with the vector. Searching the ring alone saved nothing, since its lookup is not inlined where the vector's was. Marking lookup and removal `#[inline]` made both cases slower. The vector with its ends checked first costs one use at a time only 14 more, but saves less at 100 in flight and still shifts every later use, which was what the ring set out to remove.

```rust
use base_pool::{Acquisition, Admission, MultiplexPool, MultiplexReservation, Options};
use base_scheduler::Cancellation;
use futures_lite::future::{block_on, poll_once};
use std::hint::black_box;

fn reserve(pool: &MultiplexPool<u32>) -> MultiplexReservation<u32> {
    match block_on(poll_once(pool.acquire_or_reserve(&Cancellation::never()))) {
        Some(Ok(Acquisition::Existing(permit))) => permit,
        _ => panic!("expected capacity"),
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let case = args.next().unwrap();
    let count: usize = args.next().unwrap().parse().unwrap();
    let width: usize = if case == "one" { 1 } else { 100 };
    let options = Options {
        resource_count_limit: 1,
        construction_count_limit: 1,
        waiter_count_limit: 64,
    };
    let pool = MultiplexPool::new(options).unwrap();
    let permit = match block_on(pool.acquire_or_reserve(&Cancellation::never())).unwrap() {
        Acquisition::Build(permit) => permit,
        Acquisition::Existing(_) => panic!("expected construction"),
    };
    let _resource = permit.commit(1, Admission::concurrent(width)).unwrap();
    let mut uses = Vec::with_capacity(width);
    for _ in 0..count / width {
        for _ in 0..width {
            uses.push(reserve(&pool).activate().unwrap());
        }
        for used in uses.drain(..) {
            black_box(&used);
            used.complete();
        }
    }
}
```

It was built as a binary `poolbench`, with base-pool as a path dependency, in release with `debug = "line-tables-only"`, against base-scheduler 0.10.0 and futures-lite 2.6.1, and run as `valgrind --tool=callgrind poolbench one 2000` and so on.
