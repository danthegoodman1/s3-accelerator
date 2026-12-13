# S3 Accelerator review and development plan

## Overarching goal

Keep S3 authoritative when files disappear, requests race, or nodes restart. Make the amount of work before the first byte independent of object size. Preserve the deterministic core, the independent S3 model, and the server's zero-copy hit path.

At the reviewed commit `6acc08e`, the deterministic core made it possible to reproduce timing failures without live S3 or network faults. Keep that boundary. The highest-value API changes make journal failure, request order and cancellation explicit. Start with phases 1–3 to prevent wrong responses and lost purges. This plan stands apart from [the original build plan](PLAN.md).

| Order | Outcome | Why it matters |
| --- | --- | --- |
| 1 | [Trust only intact storage](#phase-1-verify-the-slab-before-trusting-slot-records) | A clean slot record pointed at newly allocated zeroes. |
| 2 | [Make a purge survive a crash](#phase-2-make-purge-acknowledgements-durable) | An acknowledged purge left recoverable metadata. An earlier acknowledgement can also finish a later purge. |
| 3 | [Preserve read-after-write order](#phase-3-separate-operation-order-from-elapsed-time) | A delayed answer restored a stale ETag. A new reader inherited a pre-write 404. |
| 4 | [Bound the age of object headers](#phase-4-refresh-headers-independently-of-block-identity) | Metadata can remain stale through every TTL refresh when the bytes stay the same. |
| 5 | [Stop abandoned reads](#phase-5-stop-work-when-a-reader-leaves) | A disconnect in the first part still led to requests for the entire object. |
| 6 | [Apply one read-ahead limit](#phase-6-use-one-bounded-planner-for-large-reads) | Resume and single-owner reads bypass the window. A cold read can stall the node before streaming starts. |
| 7 | [Scale recovery and maintenance](#phase-7-keep-full-scans-off-the-event-loop) | Restart and write processing have quadratic paths on the node's only event loop. |
| 8 | [Propagate address changes](#phase-8-refresh-addresses-without-moving-placements) | A restarted member can be reachable by gossip while gateways keep dialing its old address. |

## Implementation principles

- Keep one owner of each state machine. Let each owner order its inputs and report cancellation and stream progress to the core. Keep clocks, files, sockets, byte buffers and worker lifetimes in the server.
- Give one component authority over each decision. The journal orders durable changes, the gateway schedules range work, and membership publishes routes. Keep the small-read fast path and the streaming first GET.
- Prefer a cold miss to a questionable hit. Preserve version checks, first-part streaming, coalescing, retries of node failures, and propagation of S3 errors. Preserve the existing scope of consistency across gateways and ring changes.
- Change [the contract](spec.md) alongside implementation. Phase 4 proposes a deliberate change to internal revalidation. Document any disk or peer format transition before rollout.

## Testing strategy

At the reviewed commit the locked workspace suite passed **366 tests**, with **24 ignored**, and workspace Clippy passed for all targets with warnings denied. The review used temporary Rust probes against the core and server. The ledgers give inputs for turning them into permanent regressions. Timing figures are local medians of five optimized runs and exclude network and disk unless stated. No AWS load run, ignored suite or mutation sweep was part of this review.

- Reproduce each failure first. For core decisions, add scenarios or properties in [the simulator](crates/sim/tests) against its own origin history. Preserve seed replay, use separate PRNG streams for new random choices and record any failing seed and commit. Test server-only effects on real files and loopback sockets.
- Each phase requires the applicable [CI checks](.github/workflows/ci.yml) and a caught [planted bug](scripts/mutants) for each changed behavior. Revisit existing mutants that edit replaced code. Run S3 conformance directly against s3proxy and through the accelerator for client-visible changes. Verify zero-copy and kernel TLS externally when changing the byte path.
- Record the revision, tests, mutant results and applicable before/after measurements in each ledger. **Complete** on a review row means the observation was verified. Work and acceptance rows track the implementation stack. Line references in review rows refer to the [reviewed revision](https://github.com/danthegoodman1/s3-accelerator/tree/6acc08e).

## Phase 1. Verify the slab before trusting slot records

**Goal**

A hit after recovery returns the recorded bytes or becomes a miss.

**Scope**

Check the slab file before creating, extending or preallocating it. Treat records for missing bytes as misses. Preserve pending purges and the node's run counter. Only trust a clean shutdown when journal operations needed to make the records safe succeeded.

**Testing plan**

Extend [restart tests](crates/server/tests/restart.rs) with a missing file, a truncated final slot, a same-length replacement and an intact control. Inject a failed clear followed by reuse, shutdown and reopen. Check the bytes of the subsequent GET. Plant unconditional trust and ignored clear failures.

**Completion gate**

No invalid slot can supply a byte before verification or refill. An intact clean restart still hits without S3. An unresolved journal failure prevents unsafe reuse and a clean mark.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 1.0 Reproduce incorrect bytes | After writing a 4 KiB slot of `0x07`, recording it, shutting down cleanly and moving only `slabs` aside, [Disk::open](crates/server/src/disk.rs#L214) recreated the file and returned `trusted = true`. After [recovery](crates/core/src/node.rs#L739), a one-byte range read returned a 206 plan pointing to zero instead of `0x07`, without verification. |
| Complete | Work | 1A Validate the slab and slot table as a pair | The slot header in `disk.rs` binds the clean mark to the original slab identity and run. Incomplete stores discard the records, legacy stores verify, and compatible extent changes retain their offsets. |
| Complete | Work | 1B Make journal failure actionable | `Disk::applied` keeps reporting failure until reopen. Write, purge and shutdown callers propagate the error. A clear sync failure closes the same barrier. |
| Complete | Test | 1C Exercise file loss and failed writes | The restart matrix and `a_failed_clear_blocks_reuse_and_a_clean_mark` passed. The two targeted mutants for inherited trust and ignored failures each failed the intended test. |
| Complete | Gate | 1D Establish safe recovery | `restart.rs` compares every byte after loss or replacement. Its clean control holds the origin count at one over two restarts. The disk test reopens after a failed clear with original bytes and no trusted record. |

## Phase 2. Make purge acknowledgements durable

**Goal**

After a node confirms, a restart cannot restore the purged metadata or blocks. A coordinator retries every outstanding peer, including after its own restart.

**Scope**

Put metadata rewrites, tombstones and sync barriers in one journal order. Retire purged slots from new reads immediately while existing readers finish. Track distinct purges of the same key. Keep the current client acknowledgement point at local durability with durable peer obligations.

**Testing plan**

Pause a rewrite before publication, purge an immutable key, then crash at each boundary. Repeat with a failed append or erase and with a crash during purge-log compaction. In [purge scenarios](crates/sim/tests/purge.rs), overlap two purges with a refill, a lost second notice, reordered acknowledgements, a pinned reader and a returning node. Mutate each ordering check.

**Completion gate**

Reopening after success yields no purged entry. Previously pinned reads may finish, new reads cannot extend their pins, and only the matching purge can clear a peer's outstanding work.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 2.0 Reproduce a lost tombstone | With metadata capacity one, replay two records for K and invalidate another key to schedule a rewrite. Delay that task and purge K. [save](crates/server/src/node_engine.rs#L797) held the tombstone in `saved_meanwhile`. [purge](crates/server/src/node_engine.rs#L368) returned success with the journal still at entry 1. Reopening without shutdown restored K. |
| Complete | Review | 2.1 Reproduce late acknowledgement and pin reuse | [Two purges](crates/core/src/node.rs#L1348) at ticks 1 and 2 followed by only the first peer's reply at 3 emptied `pending_purges()`. Separately, [Read::Stored](crates/core/src/node.rs#L955) returned 206 on a purged slot held by another reader and delayed erasure beyond the first reader's release. |
| Complete | Work | 2A Order all local changes | The journal now applies `Rewrite`, `Append`, `Retire` and `Erase` in sequence. The paused-task crash test in `restart.rs` recovered no metadata for K. |
| Complete | Work | 2B Preserve retry state | `replace_file` publishes the compacted log durably. `PendingPurge` carries a per-run generation, and repeat purges include absent peers. The simulator scopes replies to a coordinator run. |
| Complete | Work | 2C Separate lookup from retirement | `Action::Retire` replaces the slot record until a durable erase. Reopen finishes pending erasures. `a_retired_slot_cannot_gain_another_reader` covers both range paths. |
| Complete | Test | 2D Cover the crash and retry schedules | Server restart, disk, core and purge scenarios passed. Six targeted mutations failed for generation, local and peer pins, skipped recovery, torn compaction and a lost tombstone. Seed 3 caught a missing warm-check release during development and now passes. |
| Complete | Gate | 2E Verify completion | The recovery matrix covers a paused rewrite, a pending erase, a failed log replacement and a returning peer. The two-purge test rejected the first reply. The optimized simulator passed seeds 0–499. |

## Phase 3. Separate operation order from elapsed time

**Goal**

A read issued after its gateway acknowledges a write sees that write on a stable ring, even when every event occurs in one millisecond.

**Scope**

Use local monotonic operation numbers for ordering on each owner. Capture the order at request arrival, dispatch, warm check and invalidation. Use elapsed time for expiry. An older fetch may finish its original reader. Its result cannot populate a newer cache entry or answer a later reader with a pre-write failure.

**Testing plan**

Run the same schedules with equal and distinct timestamps, a gateway tick and capacity-one eviction. Exercise two gateway loops and both 404 and 5xx coalescing. Add an ordered same-tick scenario to [write tests](crates/sim/tests/writes.rs) and plant timestamp-only comparisons.

**Completion gate**

The old reply never changes a post-write HEAD or GET. Eligible earlier readers still coalesce, finish under continuous writes and do not leak markers.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 3.0 Reproduce three races | At 10 ms send HEAD then report a write through the home. Tick at 12, deliver the old answer at 13. HEAD at 14 returned the old ETag. A [warm check](crates/core/src/node.rs#L1204) overtaken in the same millisecond also restored old metadata. With the write at 11, both probes requested fresh metadata. A missing read, create and second read all at 10 shared the first read's 404 at 11. |
| Complete | Work | 3A Order gateway invalidations | Home requests keep their initial dispatch sequence. The gateway retains the write cutoff separately from LRU entries until every earlier home request has returned. |
| Complete | Work | 3B Order home waiters and warm checks | Each waiter captures the next eligible origin request at arrival. The home compares warm checks with the same sequence at invalidation. |
| Complete | Test | 3C Exercise real input order | Core tests cover same-tick 404 and 503, a displaced gateway entry and a delayed warm check. The simulator snapshots acknowledgements at dispatch. The write, scenario and cross-loop suites passed. Targeted mutations to the three checks failed. |
| Complete | Gate | 3D Prove post-write visibility | The capacity-one test includes an intervening tick. Continuous-write and same-tick scenarios passed along with optimized seeds 0–499. A marker is removed once no earlier home request remains. |

## Phase 4. Refresh headers independently of block identity

**Goal**

Mutable metadata expires at the bucket deadline, even across different process uptimes or an overwrite that preserves the bytes.

**Scope**

Keep ETag-keyed blocks and `If-Match` fills. Change internal TTL revalidation to a shared unconditional HEAD that replaces the full metadata. Invalidate mutable metadata on change events even if the ETag matches. Keep client preconditions and immutable policy intact. This changes [the consistency rules](spec.md#consistency) and may transfer more headers per refresh.

**Testing plan**

Change user metadata and content type out of band while preserving body and ETag. Verify GET, HEAD and range headers after expiry and after an event. Test a newly started gateway and joining home with older peers. Plant renewal on 304 and loss of age at startup.

**Completion gate**

The first read outside the freshness bound gets current headers. Concurrent refreshes share one HEAD, a 5xx preserves the previous validation time, and an unchanged cached body needs no GET.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 4.0 Reproduce indefinite header staleness | S3 permits [metadata changes with the same ETag](https://docs.aws.amazon.com/AmazonS3/latest/API/API_Object.html) and [conditional HEAD returns 304 on a match](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html). With a 5 s TTL and a same-tag event, a scripted origin changed `x-amz-meta-name` from v1 to v2. [Revalidation](crates/core/src/node.rs#L2564) replayed v1 at 6, 12 and 18 s. |
| Complete | Review | 4.1 Reproduce an extended TTL | The gateway sent at uptime 10 ms and received metadata aged 4,990 ms at 11 ms, with a 5,000 ms bucket TTL. HEAD still hit at uptime 100 ms. [CachedMeta](crates/core/src/gateway.rs#L1153) clamps validation to process start. [Peer metadata](crates/core/src/node.rs#L2327) uses the same subtraction. |
| Complete | Work | 4A Change refresh and event semantics | The contract now uses shared unconditional HEAD revalidation and invalidates same-tag mutable headers. The origin model retains independent header revisions for the same bytes. |
| Complete | Work | 4B Preserve elapsed age | `Validated` preserves age on both handoffs even across process start. Peer checks account for changes and restart time. |
| Complete | Test | 4C Cover both expiry paths | The new repeated-expiry, event and startup tests caught the conditional HEAD, skipped invalidation and clamped-age mutations. All 18 conformance tests passed directly and through the accelerator. |
| Complete | Gate | 4D Demonstrate bounded freshness | `expiration_refreshes_headers_even_when_the_body_is_unchanged` verifies two replacements and one HEAD each for simultaneous readers. Gateway startup, previous-home, failed refresh and two-node event tests passed. |

## Phase 5. Stop work when a reader leaves

**Goal**

A disconnected client releases its request and causes no further range dispatch. Other readers of a shared fill continue normally.

**Scope**

Give the gateway core an explicit cancellation input. Make the driver distinguish a client departure from a short node body. Cancel abandoned exchanges and release bodies, pins and waiters exactly once.

**Testing plan**

Disconnect before the head, during the first forward and with later parts queued. Stall an unanswered peer past failover. Keep a second reader on the same fill. Plant a false full-length forward and a dropped cancellation.

**Completion gate**

After cancellation, the gateway emits no new sends for that read. Outstanding tasks and pins return to baseline. A short source still resumes at the exact byte.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 5.0 Count work after disconnect | A loopback peer answered HEAD for a 1 GiB object, then returned range response heads only. At the first 32 MiB forward, 64 MiB had been requested. Simulating [a failed client write](crates/server/src/server.rs#L1167) with `forwarded(from, len, None)` and dropping the receiver raised the total requested to 1,024 MiB. |
| Complete | Work | 5A Represent cancellation explicitly | `ClientRead` owns the gateway request and cancels on drop. The server watches for socket errors while awaiting events. Both synthetic completions are gone. |
| Complete | Work | 5B Stop abandoned I/O | Pending tasks have abort handles. A timeout or abandoned exchange closes its connection. `pass_through` checks remaining readers and writes before pulling another frame. |
| Complete | Test | 5C Distinguish destination and source failures | The core timeout and cancellation test, held-forward simulator case and loopback test passed. The three cancellation mutations each failed a targeted test. |
| Complete | Gate | 5D Verify cleanup and sharing | The two-connection loopback test requested only 64 MiB of a 1 GiB object and observed both sockets close with no pending body, client or task. Shared readers and existing short-source scenarios passed, as did seeds 0–499. |

## Phase 6. Use one bounded planner for large reads

**Goal**

Bound outstanding range work and planning memory by the configured window on initial reads, home hits and retries. Start sending on the first answer.

**Scope**

Use a lazy cursor over placement boundaries. Keep the small home response and cold streaming GET. Have the gateway control the window even when one node owns everything. A single-member gateway can reserve a first range for the home to send with its metadata. Advance first-fetch admission as bytes arrive.

**Testing plan**

Count outstanding bytes, held fills and planner allocations on one and many nodes. Cover unaligned ranges, a window smaller than a chunk, partial forwards, repeated failover, stale versions and cancellation. Plant unlimited resume, eager single-owner fills and whole-object planning. Use full byte verification for correctness runs. [The scale plan](loadtest/plans/scale.toml#L45) samples [the edges](crates/load/src/run.rs#L400).

**Completion gate**

With defaults, outstanding requested ranges stay within 64 MiB on every path. A single streaming origin GET may be larger. Document block rounding separately from the disk admission budget. Preserve first-part latency, throughput and zero-copy on comparable hit runs.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 6.0 Reproduce unbounded range work | With 1 MiB blocks, 16 MiB chunks and three nodes, ending a 1 GiB home response for `b/k` after 1 MiB triggered 29 sends for 1,023 MiB in one [resume](crates/core/src/gateway.rs#L1050). On one node, HEAD followed by a GET from a gateway without metadata emitted 64 non-streaming fills totaling 1 GiB from [plan_body](crates/core/src/node.rs#L2632). The probe counted actions without moving payloads. |
| Complete | Review | 6.1 Measure time before streaming | On a uniform 192-member ring, the first GET using default admission took 0.44 ms for 1 GiB, 18.6 ms for 64 GiB and 296 ms for 1 TiB inside `Node::on_origin_response` alone. [store_first_fetch](crates/core/src/node.rs#L2511) visits every block and [admit](crates/core/src/node.rs#L3309) ranks owners before the driver drains the response. |
| Complete | Work | 6A Share one cursor and window | Arithmetic placement spans and a byte cursor plan only the available window. A resumed home response carries its failed candidates into later windows. Unit tests cover a 1 GiB response cut at 1 MiB and a 37-byte window above the 512 GiB offset. |
| Complete | Work | 6B Limit home work | Known bodies larger than the window return metadata, optionally with a reserved first part on one member. The driver schedules whole-block writes at frame boundaries, with one placement decision per run. Queued readers can still share a cold stream. Purge and last-reader release discard its cursor. |
| Complete | Test | 6C Check size independence | The simulator checks outstanding bytes, including the current forward, after every send. Seeds 0–99,999 passed at `1c14930`. The heap test measured identical allocations for 1 GiB and 1 TiB. A 12 KiB window served two reads of just over 2 MiB with one origin GET. Six planner mutations and two cached-prefix mutations were caught. |
| In Progress | Gate | 6D Verify bounded work and performance | The 1 GiB stalled download requested exactly 64 MiB. With 192 members, planning before a 1 TiB stream fell from 300 ms to 2.46 µs. All 427 tests passed including ignored tests and external sendfile, splice and kernel TLS checks. All 18 conformance cases passed directly, through one gateway and through three nodes over plaintext and TLS. At `1deed74`, 256 MiB p99 fell at [30 GETs/s](BENCHMARKS.md#same-offered-load) and rose [at saturation](BENCHMARKS.md#bulk-reads-and-queueing). Local hot throughput fell 1.4% at 32 readers. The first-range prototype beat the original bulk p99 on metal but missed it on the VM by 0.240 ms. The negotiated version has local coverage only. Keep this gate open. |
| Complete | Test | 6E Check a first range sent with metadata | A second gateway read 1,024 bytes in 16 node exchanges with a 128-byte window. A server test evicted only gateway metadata. The second GET got every byte from the cache. Seeds 3, 5 and 308 caught the prototype losing its cursor after a short first part. Five targeted mutations failed, including a peer accepting a range it had never offered. |

## Phase 7. Keep full scans off the event loop

**Goal**

Keep health checks, reads and gossip responsive as the number of extents, changed keys and ring members grows.

**Scope**

Build free space once after replay and return a fully recovered node from the startup worker before handing it to its sole owner. Expire write markers in deadline order. Bound ownership checks as a fallback window closes.

**Testing plan**

Benchmark dense and sparse replays, mixed classes and reordered records. Double the number of distinct writes inside one retention window. Resize a full cache under reads, including a second resize during reclassification. Plant a restored extent left free, premature marker expiry and stale ownership marks.

**Completion gate**

Each extent is visited once to finalize free space. An unrelated write never scans every retained key. Health probes continue during rebuild, and a single tick no longer scores the entire store against the ring. Preserve allocation order, memory bounds and eviction priority.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 7.0 Measure replay cost | [Store::restore](crates/core/src/store.rs#L377) filters the shrinking free list once per occupied extent. Restoring one 1 MiB record per extent in offset order took 20.9, 77.3 and 299.3 ms at 16,384, 32,768 and 65,536 extents. A scratch prototype filtering once after replay took 3.0, 6.0 and 13.0 ms. This measures index work only. |
| Complete | Review | 7.1 Measure live scans | [changed](crates/core/src/node.rs#L1777) retains the whole map on each change. On one node, 4,000, 8,000 and 16,000 distinct writes within one window took 6.6, 28.4 and 120.5 ms total. [disown](crates/core/src/store.rs#L560) took 19 ms for 65,536 blocks and 192 equal-weight members in one [tick](crates/core/src/node.rs#L1801). |
| Complete | Work | 7A Finalize replay once | Replay owns the partial store and reconciles free extents and slots once at finish. The startup worker returns a fully indexed node and reports table, index and total durations separately. |
| Complete | Work | 7B Expire and reclassify incrementally | A time-ordered set retains one marker per changed key through the longest origin, peer and fallback horizon. Writes retire at most one expired marker and ticks retire at most 1,024. Each tick checks up to 1,024 indexed blocks. Marks follow reservations and only become eligible at fallback expiry. A later resize starts again. |
| Complete | Test | 7C Check invariants at scale | Duplicate slots, mixed classes, reordered records, repeated deadlines, mid-scan resize, eviction priority and late fills passed. Nine targeted mutations were caught. Index cost measured 388 bytes per 1 MiB block and 311 per 4 KiB block. The [process test](crates/server/tests/metrics.rs) served probes while rebuilding 65,536 records. |
| Complete | Gate | 7D Compare scaling | [Three paired runs](BENCHMARKS.md#bounded-planning-and-recovery) against `6acc08e` cut dense index recovery from 302 to 15.5 ms, 16,000 writes from 123 to 5.97 ms and the first tick after fallback from 19.0 to 0.288 ms. The median slowest health and readiness probe pair fell from 322 to 6.15 ms. |

## Phase 8. Refresh addresses without moving placements

**Goal**

A member that restarts at a new address under the same ID and weight becomes reachable through every gateway loop, even without a membership change.

**Scope**

Publish address changes separately from placement changes. Keep placement hashes and fallback windows stable. Give the node's ring response and its peer connections the same current address map.

**Testing plan**

Restart a peer on another port inside the down grace period. Keep a healthy second peer, an idle connection to the old address and multiple gateway loops. Reorder old and new route updates. Plant suppression of address-only updates and reuse of old connections.

**Completion gate**

After convergence every loop reaches the new endpoint without changing owners, restarting gateways or creating a fallback window. A late old answer cannot move the peer back.

### Status ledger

| Status | Type | Item | Evidence / gap |
| --- | --- | --- | --- |
| Complete | Review | 8.0 Reproduce missing notification | In a two-member core probe, node 2 announced run 2 with a new address and unchanged weight. [Membership::addresses](crates/core/src/membership.rs#L178) changed, while [update_ring](crates/core/src/membership.rs#L316) emitted neither Ring nor Down. [refresh](crates/server/src/membership_engine.rs#L193) updates local peers, but [the advertised map](crates/server/src/node_engine.rs#L1522) changes only on a Ring action. |
| Complete | Work | 8A Publish and consume route updates | Nodes share one route table for dialing and advertising. Responses carry a separate address revision and optional per-member runs. Gateways refresh on mismatch and share confirmed routes across loops. Spec and wire tests cover legacy peers. |
| Complete | Work | 8B Retire stale connections | Idle and returning connections are checked on endpoint changes. Confirming an unversioned seed at the same address preserves a live socket. The external TCP timer check passed after this correction. |
| Complete | Test | 8C Exercise address-only restarts | The membership and simulator tests keep placement stable. All 18 cluster tests and 15 resize scenarios passed. The tests caught missed notification, stale rollback and reuse of both idle and busy sockets. |
| Complete | Gate | 8D Verify convergence | The port-change test removes the seed and old node after convergence. Four pinned clients, one per loop, each read a fresh key through the replacement. The advertised ring was equal before and after. Pool tests exercise late answers and closed routes. |
| Complete | Test | 8E Probe after an identity renewal | Seed 40286 reproduced a departed peer remaining in the ring on `7b9ca7f`. With probes restarted, the last survivor was alone at tick 30,000 and all 1,173 reads completed. The membership and seed tests caught stopped probes, advertising a prior run and treating a rename as proof of liveness. |
