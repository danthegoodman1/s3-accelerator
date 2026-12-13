# Benchmarks

`crates/bench` runs a storage node and a gateway, each its own process, on one machine's NVMe drive, in front of an in-process stand-in for S3 that answers after 20 ms and never limits them. Every figure comes from outside the server: the clients' clocks, the bytes the stand-in sent, the kernel's counters of each process's CPU time and writes (`/proc/<pid>/stat`, `/proc/<pid>/io`), and the drive's reads (`/proc/diskstats`). The clients run on the same machine and share its CPU with the servers.

```console
cargo build --release -p s3-accelerator -p s3-accelerator-bench
target/release/s3-accelerator-bench
```

With `--metadata on`, the node looks up the bucket's origin, and the gateway the client, in the reference metadata service rather than their configs.

Both processes serve their admin listener. Between workloads, the benchmark waits until the node's metrics show no fills in progress and it has written nothing for half a second, so each workload starts after the last one's blocks are durable. `--scrape-ms MS` also scrapes each process's `/metrics` every `MS` milliseconds during the workloads.

## Bounded planning and recovery

The cold GET benchmark times the work between receiving the origin's response head and returning control to the server. With a 1 TiB object on a 192-member ring this took **300 ms before and 2.46 µs after**. The first decision now covers one batch. Subsequent batches run as the body arrives. This measurement excludes transport, payloads and disk I/O. The [EC2 tests](#time-to-first-byte-on-the-same-ec2-hosts) measure what a client sees.

![Time spent in the core for six operations on a logarithmic time axis. The table below gives the values.](docs/core-scaling.svg)

| Operation | Input sizes | Original, ms | Updated, ms |
| --- | --- | --- | --- |
| Cold GET, 192 equal owners | 1, 64, 1,024 GiB | 0.284, 18.8, 300 | 0.00322, 0.00247, 0.00246 |
| Resume after 1 MiB, three owners | 1, 64, 1,024 GiB | 0.0110, 0.748, 16.3 | 0.00105, 0.00091, 0.00082 |
| Distinct writes inside one window | 4k, 8k, 16k keys | 6.63, 28.2, 123 | 1.29, 3.23, 5.97 |
| Rebuild a full index | 16,384, 32,768, 65,536 extents | 20.7, 77.2, 302 | 3.67, 7.35, 15.5 |
| Rebuild with mixed sizes, one in eight occupied | Same extent counts | 4.98, 18.9, 78.3 | 0.704, 1.46, 3.59 |
| First tick after fallback, 192 members | Same counts, one block per extent | 4.59, 9.21, 19.0 | 0.284, 0.285, 0.288 |

To repeat, run the [scaling example](crates/server/examples/scaling.rs) on the new checkout. For the original revision `6acc08e`, copy [the version of the example before the first-part offer](https://github.com/danthegoodman1/s3-accelerator/blob/1deed74/crates/server/examples/scaling.rs) into the same path. Both versions measure the same operations. Each invocation reports the median of five fresh instances. The table takes the median of three invocations per build, alternating which runs first, on CPU 2 of an Intel Core Ultra 9 285 with Rust 1.98.0.

```console
taskset -c 2 cargo run --release --locked -p s3-accelerator --example scaling
cargo test -p s3-accelerator-core --test memory -- --nocapture
cargo test --release -p s3-accelerator --test metrics health_probes_during_a_dense_restart -- --nocapture
```

- **Read planning.** At both 1 GiB and 1 TiB the allocation test counted 11,756 heap bytes with one owner, 11,720 with three owners and 9,156 on resume with three owners. These counts exclude payloads and socket buffers. A stalled 1 GiB read requested exactly 64 MiB. A cold GET can stream through a smaller window. A server test read just over 2 MiB twice with a 12 KiB window and one origin GET.
- **Recovery.** The example includes index and free-list construction. In a separate process test with 65,536 records, the median slowest pair of HTTP probes to `/healthz` and `/readyz` fell from 322 to 6.15 ms across three restarts. The probes completed 2 and 14 pairs respectively during recovery. Replay builds free lists once on the startup worker. The API is now `Store::replay`, then `Replay::restore` for each record and `Replay::finish` to obtain the usable store.
- **Resize.** The benchmark jumps over the whole fallback window. Each subsequent tick checks up to 1,024 blocks. A scan still has to visit the rest. If no known unowned block is available during an unfinished scan, admission can wait to preserve eviction priority.

### Local time to first byte

With the default benchmark there are only 32 responses in the page-cache row, so p99 is the slowest response. The following command repeats that same 2 GiB working set 32 times. It measures 1,024 complete 64 MiB reads per row with neither drive reads nor S3 traffic during the hot steps.

```console
taskset -c 0-7 target/release/s3-accelerator-bench --only hits --clients 32 --scale 0.25 --hit-passes 32
```

On the same Intel host, the same driver ran nine paired rounds with the build order rotated. Each cell is the median of the nine runs for that build. We used a temporary user with an independent pipe quota so each pipe could grow to 256 KiB. Under a shared user that had reached its quota, the kernel supplied 8 KiB pipes and a single reader on the original build fell from about 12 to 3.2 GiB/s.

| Workload | Original `6acc08e` p50 / p99, ms | Updated `1deed74` p50 / p99, ms | Original GiB/s | Updated GiB/s |
| --- | ---: | ---: | ---: | ---: |
| 64 MiB, 32 readers, page cache | 5.17 / 40.02 | 4.24 / 27.51 | 25.80 | 25.43 |
| 64 MiB, one reader, page cache | 0.12 / 0.24 | 0.08 / 0.18 | 13.11 | 13.09 |
| 64 MiB, 32 readers, drive | 0.36 / 1.22 | 0.41 / 3.38 | 5.54 | 5.60 |
| 64 KiB range, 32 readers | 0.32 / 0.45 | 0.31 / 0.41 | 5.66 | 5.74 |

With 32 readers, the median hot p99 improved while median throughput fell 1.4%. The p99 for those hot reads ranged from 11.38 to 44.70 ms on the original and 10.50 to 40.56 ms on the update. Both the median and p99 for drive reads were worse on the update. There are just 64 drive reads per pass, so p99 here is the slowest response. It ranged from 0.70 to 20.71 ms on the original and 0.90 to 7.01 ms on the update.

In six earlier rounds against `cd20350`, sending the first 8 KiB from the event loop took the median hot p99 from 39.76 to 10.29 ms at 32 readers. Throughput fell from 25.74 to 25.34 GiB/s. Different initial send sizes, yielding the relay after every 4 MiB and merging adjacent file sends did not reliably improve both metrics. The [external trace test](crates/server/tests/zero_copy.rs) checks which thread called `sendfile` for each byte, then repeats the read after dropping those pages.

## Results

A run at commit time. Runs on this machine vary widely from one to the next: it hosts other services, the page cache keeps different blocks from run to run, and the drive syncs more slowly after hundreds of GiB of writes. A workload that should hit the page cache sometimes reads the drive, and single rows move by a factor of two or more. The next section gives the range over several runs.

Machine: Intel(R) Core(TM) Ultra 9 285, 24 threads, 125 GiB of memory, Micron MTFDKBA2T0TGD-2BK15ABLT, Linux 7.0.0-30-generic. S3's stand-in waits 20 ms before each answer. 32 clients unless noted.

### Hits and fills

| Workload | Requests | GiB served | GiB/s | First byte p50 | First byte p99 | GiB from S3 | GiB the node wrote | GiB read from the drive | Node CPU s/GiB | Gateway CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| First reads (fills) | 256 | 16.00 | 3.62 | 34.38 ms | 56.51 ms | 16.00 | 9.00 | 0.00 | 1.92 | 0.14 |
| Hits | 256 | 16.00 | 1.33 | 1.25 ms | 117.28 ms | 3.24 | 3.25 | 12.64 | 0.97 | 0.21 |
| Hits from the page cache | 32 | 2.00 | 15.84 | 12.29 ms | 34.36 ms | 0.00 | 0.00 | 0.00 | 0.09 | 0.06 |
| Hits from the page cache, 1 client | 32 | 2.00 | 8.07 | 0.41 ms | 0.93 ms | 0.00 | 0.00 | 0.00 | 0.09 | 0.09 |
| Hits from the drive | 256 | 16.00 | 2.35 | 0.68 ms | 7.47 ms | 0.00 | 0.00 | 15.99 | 0.53 | 0.28 |
| 64 KiB range hits | 20000 | 1.22 | 2.34 | 0.77 ms | 1.65 ms | 0.00 | 0.00 | 0.00 | 0.30 | 0.42 |
| 64 KiB range hits, 1 client | 1000 | 0.06 | 0.85 | 0.03 ms | 0.48 ms | 0.00 | 0.00 | 0.00 | 0.33 | 0.66 |
| 64 KiB range misses, 1 client | 200 | 0.01 | 0.00 | 22.61 ms | 83.40 ms | 0.01 | 0.00 | 0.00 | 12.29 | 4.10 |

256 objects of 64 MiB, which the cache admits on their first read. The node's fill budget is 4 GiB, and each block holds its share from its fill's start until it is durable; the drive's writes trail S3's bodies, so misses past the budget stream from S3 without admission. "Hits" reads every object again, more than the page cache keeps of blocks read once; "Hits from the page cache" rereads 2 GiB of them, and "Hits from the drive" reads them all after the slab file leaves the page cache. A miss's first byte includes S3's 20 ms.

### Scan and reread

| Workload | Requests | GiB served | GiB/s | First byte p50 | First byte p99 | GiB from S3 | GiB the node wrote | GiB read from the drive | Node CPU s/GiB | Gateway CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| Hot set, read three times | 606 | 6.05 | 2.68 | 28.71 ms | 98.25 ms | 4.03 | 2.02 | 0.00 | 1.49 | 0.10 |
| Scan of 3× the cache, with hot reads | 2802 | 26.00 | 7.25 | 25.53 ms | 82.08 ms | 12.01 | 0.00 | 0.00 | 0.54 | 0.09 |
| Zipf rereads of 2× the cache | 3000 | 26.33 | 8.94 | 9.67 ms | 86.52 ms | 8.32 | 3.07 | 0.00 | 0.69 | 0.09 |

A 4.0 GiB cache; a hot set of 202 objects (2.0 GiB), a scan of 1401 objects (12.0 GiB) and a Zipf (s = 1) set of 929 objects (8.0 GiB), sizes log-uniform from 64 KiB to 64 MiB. The doorkeeper admits a block on its second read. During the scan, S3 sent 12.01 GiB of scan objects and 0.00 GiB of hot ones. Zipf rereads: byte hit ratio 68.4%, and the node wrote 0.117 bytes per byte served.

### Size shift

| Workload | Requests | GiB served | GiB/s | First byte p50 | First byte p99 | GiB from S3 | GiB the node wrote | GiB read from the drive | Node CPU s/GiB | Gateway CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| Small objects, with hot reads | 24230 | 6.40 | 0.22 | 23.05 ms | 63.59 ms | 2.40 | 1.21 | 0.04 | 1.48 | 0.49 |
| Large objects, with hot reads | 218 | 6.41 | 3.80 | 48.55 ms | 696.71 ms | 2.41 | 1.18 | 0.00 | 0.78 | 0.09 |

A 4.0 GiB cache, filled by reading twice a cold set of 64 MiB objects (4.0 GiB), then a hot set of them (2.0 GiB) three times. Then new objects, each read twice so the doorkeeper admits them, with the hot set read twice more among them: 12083 small objects (1.20 GiB, log-uniform from 4 KiB to 512 KiB), or, as the control, 77 of 16 MiB (1.20 GiB). S3 sent 0.00 GiB of hot objects again among the small objects, and 0.00 GiB among the large.

### Transports

| Workload | Requests | GiB served | GiB/s | First byte p50 | First byte p99 | GiB from S3 | GiB the node wrote | GiB read from the drive | Node CPU s/GiB | Gateway CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|
| Hits, plaintext | 64 | 4.00 | 20.93 | 12.46 ms | 20.65 ms | 0.00 | 0.00 | 0.00 | 0.07 | 0.04 |
| Hits, kernel TLS | 64 | 4.00 | 7.90 | 8.94 ms | 21.61 ms | 0.00 | 0.00 | 0.00 | 0.66 | 1.25 |
| Hits, userspace TLS | 64 | 4.00 | 0.90 | 63.35 ms | 73.40 ms | 0.00 | 0.00 | 0.00 | 0.58 | 1.11 |

64 objects of 64 MiB, read once to fill and again to measure. Both the clients' link and the gateway's link to the node use the transport. The clients decrypt in userspace, on the same machine.

## Phase 7 before and after

Three runs each of the hits section on the same day, of the code before Phase 7 (`f5e7389^`) and at the end of it; ranges are the lowest and highest.

| Workload | Before: GiB/s | After: GiB/s | Before: first byte p99 | After: first byte p99 | Before: node CPU s/GiB | After: node CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|
| First reads (fills) | 1.63–2.26 | 3.42–4.38 | 60–1403 ms | 57–267 ms | 0.82–2.00 | 1.33–1.92 |
| Hits, while unstored objects fill | 0.84–3.92 | 1.33–6.17 | 967–5502 ms | 117–2462 ms | 1.20–1.31 | 0.92–1.80 |
| Hits from the page cache, 1 client | 7.55–8.59 | 8.07–8.34 | 0.78–1.09 ms | 0.73–0.93 ms | 0.07–0.10 | 0.09 |
| 64 KiB range hits | 2.34–2.53 | 0.83–2.40 | 1.38–1.98 ms | 1.65–23.03 ms | 0.54–0.56 | 0.30–1.89 |
| 64 KiB range hits, 1 client | 0.15–0.21 | 0.05–0.85 | 0.74–0.80 ms | 0.44–22.70 ms | 1.64–1.80 | 0.33–2.13 |
| 64 KiB range misses, 1 client | | | 27–64 ms | 66–83 ms | 5.73–7.37 | 10.65–12.29 |

The low ends after Phase 7 of the range hits and the high end of "Hits" come from one run, whose drive synced slowly: its range hits read S3 and the drive rather than the page cache. In the other two, 64 KiB range hits ran at 2.34 and 2.40 GiB/s, 0.80 and 0.85 from one client, and "Hits" reached a p99 of 117 and 366 ms.

- **Fills** run 1.6 to 2 times as fast: S3's bodies arrive on worker threads (7C), off the event loop that used to receive and relay every byte.
- **Hits while objects fill** keep their first byte: p99 fell from about a second to a few hundred milliseconds, since fills no longer occupy the event loop.
- **Small range hits** cost the node half the CPU and reach four times the throughput from one client: a run the page cache holds goes out with `sendfile` from the event loop, and a small reply leaves in one write (7E).
- **Range misses** cost the node about twice the CPU, as each S3 request now crosses to a worker thread and back. Their p99 reached 64 ms in one run of three before Phase 7 and in every run at its end, with some misses waiting 25 to 80 ms longer than S3 took to answer. Once the journal thread (7I) and reads before the sync (7J) landed, four runs put the p99 at 23.2 to 23.7 ms, S3's 20 ms and a few more.

## Origins and clients from the metadata service

Six runs each of the hits section, with the bucket's origin in the node's config and in the reference metadata service: first alternating, then two of one and two of the other. Every range overlaps. The node looked the bucket up once per run with the service, and finding a fresh entry costs a request 46 ns on the node's thread, against 15 ns from the config (`origins::tests::cost_of_finding_an_origin`).

| Workload | Config: GiB/s | Service: GiB/s | Config: first byte p99 | Service: first byte p99 | Config: node CPU s/GiB | Service: node CPU s/GiB |
|---|--:|--:|--:|--:|--:|--:|
| First reads (fills) | 3.52–4.16 | 3.49–4.22 | 58–161 ms | 55–197 ms | 1.44–1.92 | 1.34–1.95 |
| Hits | 2.62–7.53 | 3.68–7.26 | 189–349 ms | 229–357 ms | 0.55–2.19 | 0.59–2.17 |
| Hits from the page cache, 1 client | 7.97–9.28 | 8.23–8.91 | 0.60–0.89 ms | 0.70–1.73 ms | 0.07–0.11 | 0.07–0.09 |
| 64 KiB range hits | 2.30–2.46 | 2.18–2.49 | 1.28–1.81 ms | 1.45–21.50 ms | 0.24–0.31 | 0.22–0.48 |
| 64 KiB range hits, 1 client | 0.67–1.03 | 0.27–1.19 | 0.37–0.60 ms | 0.27–0.79 ms | 0.16–0.66 | 0.33–0.49 |
| 64 KiB range misses, 1 client | | | 23.2–23.8 ms | 23.2–23.7 ms | 11.47–14.75 | 10.65–13.11 |

With the gateway's client from the service too, four more runs, with the service, without, without and with, looked the bucket and the key up once each per run, and finding a fresh key costs a request 38 ns on the gateway's thread, against 29 ns from the config (`clients::tests::cost_of_finding_a_client`). Single-client page-cache hits ran at 8.50 and 8.94 GiB/s with the service and 9.73 and 8.16 without, and 64 KiB range misses' p99 at 23.6 and 23.9 ms against 23.5 and 23.3. The drive turned away most fills in three of the four, which then read S3 and the drive on hits.

The wide ranges come from the drive. The node wrote 7.4 to 9.4 GiB while filling in eight runs, and 0.6 to 3.2 GiB in the other four, two of each mode. In those four, the drive's writes trailed S3's bodies so far that the fill budget turned most blocks away (13,706 and 15,401 refusals in the last run of each mode, against 2,999 in a run that stored 9.3 GiB), so fills ran faster with longer tails, and later hits went to S3. The alternating runs made it look like the service's doing: three service runs in a row wrote less. With two of each in a row, the second run of each mode wrote less.

## Where the time goes

`perf` sampled the node and the gateway through the "Hits and fills" section, both built with frame pointers (`RUSTFLAGS="-C force-frame-pointers=yes"`). The benchmark prints each process's PID and each workload's window in `CLOCK_MONOTONIC` seconds, so `perf record -k CLOCK_MONOTONIC` samples split by workload with `perf report --time`:

```console
sudo perf record -k CLOCK_MONOTONIC -F 299 -g -p <pid> -o node.data
sudo perf report -i node.data --time <from>,<to> --sort comm --no-children
```

Before Phase 7, as shares of each process's CPU in each workload:

- **Fills:** the node's event loop, its one thread, took 73%. It received S3's bodies into memory through the S3 client (28%, in `recvfrom`) and wrote them to the gateway from memory (30%, in `sendto`), zeroing fresh pages and copying buffers besides; worker threads wrote the blocks. Every byte crossed the event loop twice.
- **Hits from the page cache and the drive:** the node's workers spent 98% in `sendfile` and the gateway 89% in `splice`: the bytes themselves.
- **64 KiB range hits:** the cost was per request. The node's event loop wrote each response head (22%) and a small body from memory (17%), and handed each `sendfile` to a worker, whose wakeups cost 5 to 16% in `futex`. The gateway spent 28% reading and writing heads and 15 to 18% in `splice`.

After Phase 7's first changes, fills moved to worker threads and ran faster, and 74% of the node's CPU during fills went to spinning in the kernel (`osq_lock`, `rwsem_spin_on_owner`): many threads wrote blocks into the one slab file at once, and ext4 takes one buffered write into a file at a time. Writes now copy their bytes into the file under a mutex, so the threads waiting sleep.

## The storage layout

The spec left the layout open until benchmarks tested its three risks. It stays: slots of power-of-two size classes in extents, served with `sendfile`, with two changes.

- **Class shifts.** An extent larger than a block gives up hot blocks when a class needs room: emptying it evicts every block it holds. The size shift fills a 4 GiB cache with 1 MiB blocks and a hot set, then admits 1.2 GiB of small objects that need smaller classes. With 64 MiB extents, S3 sent 0.14 GiB of the hot set again; with one-block extents, none. The benchmark's clients admit hot and cold objects in separate batches, so its extents mix them little. `a_shift_to_smaller_blocks_keeps_the_hot_set` replays the shift against the store with hot and cold blocks sharing extents, as concurrent fills leave them: with one-block extents the hot set keeps every block, and with extents of 64 largest slots the same scenario misses 752 of its 4,096 hot reads. Extents now default to one block. A class that needs room empties the extent eviction's last victim left, which holds the coldest blocks and needs no scan of millions of extents; the extent with the fewest blocks, the earlier choice, can hold only hot ones (`emptying_an_extent_follows_eviction`).
- **The kernel's memory.** Rereads of blocks the page cache holds reached 16.8 GiB/s, and the same hits after the slab file left the page cache read the drive at 4.9 GiB/s. A pass over 16 GiB of blocks read once kept few of them cached, as the kernel ranks pages read twice above pages read once, and a scan of three times the cache sent none of the hot set back to S3.
- **Random writes.** The node writes what it admits and little more: 2.02 GiB for a 2 GiB hot set, and 0.13 bytes per byte served under Zipf rereads. A sync per block holds the drive to a fraction of its write bandwidth: 1 MiB writes each followed by a sync reached 219 MB/s into preallocated space and 422 MB/s over written space, and the same writes from 32 threads sharing each sync reached 2.2 GiB/s. Block writes now share syncs. What small random writes cost a drive's wear these benchmarks cannot see; a log-structured store would turn fills into sequential writes if a drive's wear counters show the need.

## Defects the benchmarks found

- **Large folios.** On Linux 7.0, ext4 caches a large write in one large folio. A small slot carved from space a larger block held lies inside that folio, which dropping the slot's pages leaves cached, so the node waited 30 seconds for the pages to go and then gave the write up: no small block reached the disk once extents changed class. The node now drops the whole largest slot's span when a slot's pages stay (`small_blocks_take_space_that_held_larger_ones`).
- **Crypto on the gateway's event loop.** Kernel TLS hits reached 1.79 GiB/s, with the gateway's one event-loop thread splicing, and so encrypting and decrypting, every byte. Relays over kernel TLS now run on worker threads: 7.67 GiB/s.
- **A sync per block.** Concurrent block writes each synced the slab file; they now share each sync.
- **Spinning on the slab file's lock.** With fills on worker threads, three quarters of the node's CPU during fills went to threads spinning on the slab file's lock. A mutex around each write's copy into the file brought fills from 3.2 to 4.0 node CPU seconds per GiB down to 1.3 to 1.9, below the 2.0 before Phase 7.
- **Splitting what the window holds.** A read's parts to one owner were split at half the read-ahead window even when the window held the whole body, which gained nothing and cost a single client's throughput. Parts split only while runs remain beyond the window.
- **Settling before fills end.** The benchmark waited for half a second without writes before each workload. A sync that ran longer, with writers throttled behind it, ended the wait early, and a hit workload then waited on the last one's writes: plaintext hits ran at 0.62 GiB/s. The benchmark now waits for the node's metrics to show no fills in progress: 20.9 to 21.9 GiB/s.

## Load tests on AWS

`loadtest/` runs the cluster on EC2 in us-east-1a in front of a real S3 bucket, and checks every byte of every response against the object's known contents. Clients' figures come from the load generator's clocks over each step's measured window, processes' from their `/metrics`, and hosts' from `/proc` and the network card's `ethtool` counters. Runs of 2026-10-01; their reports stay in `loadtest/runs/`, out of the repository. Gb/s below are decimal gigabits: a GiB/s is 8.59 Gb/s.

### Phase 11: one gateway thread

`full-20261001-152652`: 4 i4i.4xlarge nodes (16 vCPUs, one 3.75 TB drive, 25 Gb/s on burst credits and 9.375 Gb/s without) with 256 GiB of cache each, and 4 c6in.8xlarge clients (32 vCPUs, 50 Gb/s), each running a gateway; 2.3 TiB of objects. Of 65 million requests through the cache, two failed: S3's own 500 to a write, passed through, and one read that timed out during a rolling restart. Latencies here include a millisecond the load generator waited before each request, which Phase 12 removed.

| Workload | Requests/s | GiB/s | First byte p50 | p99 | What limited it |
|---|--:|--:|--:|--:|---|
| Small hits, 4-256 KiB, 64 connections per client | 66,562 | 3.85 | 3.79 ms | 5.05 ms | Each gateway's one thread, at a core: about 14,600 requests/s per client |
| 256 MiB hits, 64 connections per client | 45 | 11.23 | 4.93 ms | 45 ms | The nodes' network on burst credits; after an hour, 1.1 GiB/s each without them |
| S3 directly, small objects | 18,327 | 1.06 | 32 ms | 146 ms | S3 answered 30% with 503 on a new bucket |
| S3 directly, 256 MiB objects | 84 | 20.91 | 102 ms | 198 ms | |

### Phase 12: every core

`rate-20261001-211850` and `rate8`: Phase 11's hosts with four, then eight, node processes per host, and gateways of 32 loops. 373 million requests, every one answered.

| Workload | Requests/s | GiB/s | First byte p50 | p99 | What limited it |
|---|--:|--:|--:|--:|---|
| One connection per client | 12,813 | 0.74 | 0.33 ms | 0.46 ms | The round trip |
| Small hits, 64 connections per client | 195,660 | 11.30 | 0.55 ms | 4.29 ms | The nodes' network: 25 Gb/s each, at 15-18% CPU |
| Small hits, 1,024 connections per client | 196,886 | 11.37 | 1.19 ms | 59 ms | The same |
| 4 KiB range hits, 64 connections, 4 nodes per host | 566,777 | 2.16 | 0.43 ms | 0.88 ms | The busiest node processes' threads, at a core, on hosts at 20% |
| 4 KiB range hits, 256 connections, 8 nodes per host | 813,561 | 3.10 | 1.06 ms | 3.68 ms | The client hosts' CPU, 79-85%: each gateway took about 19 cores and the load generator most of the rest |

`bandwidth-20261001-215017`: 2 m8idn.32xlarge nodes (128 vCPUs, 496 GiB of memory, two 3.8 TB drives, 200 Gb/s), one process each with 1 TiB of cache, and 5 c6in.16xlarge clients (64 vCPUs, 100 Gb/s) with gateways of 64 loops, over 512 large objects, 128 GiB, warmed into the cache. Every request answered.

| Workload | GiB/s | Each node | Node CPU | Note |
|---|--:|--:|--:|---|
| S3 directly, 64 connections per client | 27.39 | | | About 88 MiB/s per connection |
| 256 MiB hits, 16 connections per client | 42.73 | 21.37 GiB/s | 3% | |
| 256 MiB hits, 64 connections per client | 45.56 | 22.78 GiB/s, 195.7 Gb/s | 2% | The network card held back 126 million packets (`bw_out_allowance_exceeded`) |
| 256 MiB hits, 128 connections per client | 45.29 | 22.65 GiB/s | 1-2% | |
| 8 MiB range hits, 128 connections per client, 5,895 a second | 46.05 | 23.03 GiB/s, 197.8 Gb/s | 2% | |
| 256 MiB hits after dropping the page cache | 39.98 | 19.99 GiB/s | 13-20% | Each node read its 64 GiB from its drives once, then from the page cache |

Each node's figure counts object bytes; TCP, IP and Ethernet headers add about 0.7% on 9,001-byte frames, which brings the nodes to 197-199 Gb/s of their 200.

### Phase 13: a cheaper request path

`rate13`: Phase 12's `rate8` hardware and layout (4 i4i.4xlarge nodes with eight node processes each, 4 c6in.8xlarge clients with gateways of 32 loops), after the read-ahead, the allocation cuts and the cached signing key. 276 million requests; S3 answered 25 of the million cold reads in `warm-small` with a 5xx, which the gateways passed on, and every other request was answered.

| Workload | Requests/s | GiB/s | First byte p50 | p90 | p99 | p99.9 | Gateway CPU per request |
|---|--:|--:|--:|--:|--:|--:|--:|
| One connection per client | 13,654 | 0.79 | 0.28 ms | 0.33 ms | 0.38 ms | 0.44 ms | |
| Small hits, 256 connections per client | 196,148 | 11.33 | 0.80 ms | 4.93 ms | 29 ms | 55 ms | |
| 4 KiB range hits, 64 connections per client | 691,839 | 2.64 | 0.35 ms | 0.45 ms | 0.59 ms | 0.81 ms | |
| 4 KiB range hits, 256 connections per client | 911,555 | 3.48 | 0.56 ms | 1.11 ms | 16 ms | 24 ms | 86 µs of a vCPU |
| 4 KiB range hits, 1,024 connections per client | 944,692 | 3.60 | 0.83 ms | 3.58 ms | 104 ms | 125 ms | 86 µs of a vCPU |

4 KiB range hits rose 12% at 256 connections, from 813,561 a second to 911,555, and reached 944,692 at 1,024. Each gateway still took about 20 of its host's 32 vCPUs, and the client hosts ran at 72-76%, so the client hosts' CPU still set the limit; the node hosts ran at 32-41%. A request cost the gateway 86 µs of a vCPU against `rate8`'s 93 µs, 8% less, where one loop on a workstation gained 40%: the trims cut the gateway's own work, and on c6in most of a request's cost lies elsewhere, likely in the kernel's TCP and the network driver, which a profile on AWS would confirm. Small hits stayed at the nodes' network limit, and one connection's first byte fell from 0.33 ms to 0.28 ms. Past 256 connections, the client hosts queue: p99 rose to 16 ms at 256 and 104 ms at 1,024.

### Scale test: the cache against S3

`scale`, `scale-2` and `scale-1proc` (`loadtest/plans/scale.toml`): 10 c8in.16xlarge clients (64 vCPUs, 100 Gb/s), each running its gateway, read one dataset from S3 directly and through 6 m8idn.32xlarge nodes (128 vCPUs, 200 Gb/s, two 3.8 TB drives) with 1 TiB of cache each. Small objects and ranges ran 32 node processes per host; `scale-1proc` ran large objects with one. c6in.16xlarge and m6in.16xlarge clients were out of capacity in the zone. Connections are per client; rates are totals.

| Workload | Target | Requests/s | GiB/s | First byte p50 | p90 | p99 | p99.9 |
|---|---|--:|--:|--:|--:|--:|--:|
| 4-256 KiB objects, 1 connection | S3 | 218 | 0.01 | 35 ms | 73 ms | 120 ms | 220 ms |
| | Cache | 13,591 | 0.79 | 0.66 ms | 0.93 ms | 1.20 ms | 1.43 ms |
| 4-256 KiB objects, 64 connections | S3 | 17,595 | 1.02 | 25 ms | 60 ms | 110 ms | 225 ms |
| | Cache | 373,341 | 21.56 | 0.49 ms | 1.38 ms | 20 ms | 26 ms |
| 4-256 KiB objects, 256 connections | Cache | 521,240 | 30.11 | 0.52 ms | 2.25 ms | 47 ms | 147 ms |
| 4 KiB ranges, 64 connections | S3 | 20,694 | 0.08 | 26 ms | 48 ms | 98 ms | 215 ms |
| | Cache | 1,642,343 | 6.27 | 0.38 ms | 0.51 ms | 0.65 ms | 0.79 ms |
| 4 KiB ranges, 256 connections | Cache | 2,721,604 | 10.38 | 0.55 ms | 1.34 ms | 10 ms | 13 ms |
| 4 KiB ranges, 1,024 connections | Cache | 3,696,502 | 14.10 | 1.00 ms | 7.23 ms | 22 ms | 42 ms |
| 256 MiB objects, 16 connections | Cache | 416 | 103.93 | 1.22 ms | 1.98 ms | 3.26 ms | 5.12 ms |
| 256 MiB objects, 64 connections | S3 | 217 | 54.33 | 87 ms | 130 ms | 176 ms | 229 ms |
| | Cache | 459 | 114.73 | 2.78 ms | 5.76 ms | 11 ms | 211 ms |
| 256 MiB objects, 256 connections | S3 | 438 | 109.45 | 34 ms | 97 ms | 143 ms | 190 ms |
| | Cache | 452 | 112.93 | 211 ms | 219 ms | 420 ms | 745 ms |

- **Small objects and ranges:** 21 times S3's request rate for small objects and 79 times for 4 KiB ranges at 64 connections, first byte under a millisecond. Nothing ran out: at 3.7 million ranges a second the client hosts were 42-44% busy and the node hosts 12%, while p99 rose to 22 ms. Small hits at 256 connections climbed from 407,000 to 632,000 a second over the step without a host near its limit. Both point at queueing in the request path, not at a resource.
- **Large objects:** with one node process per host, the cache gave the clients 104 GiB/s at 16 connections and 115 GiB/s at 64, the clients' 1 Tb/s, each node sending about 170 Gb/s at 4% CPU; S3 gave 54 GiB/s at 64 connections and 109 at 256. At 256 connections the cache's reads queue at the clients' network cards, so its first byte waits 211 ms.
- **Large objects across 192 ring members:** with 32 node processes per host, 256 MiB hits gave 43 GiB/s at 16 connections, 58 at 64, 50 at 128 and 13.5 at 256, where 667 reads timed out, with clients at 5-6% CPU and nodes at 1-2%. A gateway held 35,744 connections to nodes, most with receive windows near 250 KB. A rerun on fresh hosts with the same layout did not collapse; see the next section.
- **A cold set read three times** (`cold-medium`, about 870 GiB a pass): 20.5 GiB/s over the three passes; the block hit rate stays at zero while the first pass streams and the second admits, then holds at 100%.
- **Errors:** S3 answered 67 of the 4.0 million direct requests with a 500, and one timed out; the cache passed on S3's 500s for 14 fills.


### Cluster TCP timers, and a rerun on fresh hosts

`ab-linux`, `ab-cluster` and `ab-20ms`: the scale test's hardware again, on new instances, with 32 node processes per host for every workload. The three runs share one deploy and differ only in the timers on links among gateways and nodes: Linux's (a 200 ms minimum retransmission timeout, and loss probes that allow for a 200 ms delayed ACK), the cluster's 5 ms for both, and a 20 ms floor with the 5 ms delayed ACK.

| Workload | Timers | GiB/s | First byte p50 | p99 | p99.9 | Segments resent | Retransmission timeouts |
|---|---|--:|--:|--:|--:|--:|--:|
| 256 MiB objects, 16 connections | Linux | 110.63 | 1.40 ms | 3.57 ms | 7.17 ms | | |
| | 5 ms | 115.84 | 1.81 ms | 6.01 ms | 9.79 ms | | |
| | 20 ms floor | 115.79 | 1.72 ms | 5.47 ms | 24 ms | | |
| 256 MiB objects, 64 connections | Linux | 115.22 | 2.90 ms | 15 ms | 213 ms | 14.8 million | 6,057 |
| | 5 ms | 115.23 | 3.10 ms | 13 ms | 19 ms | 24.0 million | 13,562 |
| | 20 ms floor | 115.30 | 3.01 ms | 18 ms | 31 ms | 25.4 million | 15,674 |
| 256 MiB objects, 256 connections | Linux | 112.57 | 2.45 ms | 209 ms | 229 ms | 47.6 million | 176,917 |
| | 5 ms | 105.99 | 3.52 ms | 24 ms | 42 ms | 85.9 million | 1,526,360 |
| | 20 ms floor | 109.19 | 3.42 ms | 36 ms | 1,044 ms | 87.3 million | 1,101,104 |

- **The tail at full network cards:** at 64 and 256 connections per client, the clients' cards drop packets past their allowance, and with Linux's timers each loss that a timeout recovers costs 200 ms: p99.9 of 213 ms at 64 connections, and p99 of 209 ms at 256. The 5 ms timers bring those to 19 ms and 24 ms. They resend about 1.8 times the segments, 4.7-5.6% of what each node sent at 256 connections against 2.7-2.9%, which costs 6% of throughput there.
- **A 20 ms floor** resends as much as 5 ms but recovers more slowly: backed-off timeouts start from 20 ms, and p99.9 reached a second at 256 connections. The cluster keeps 5 ms.
- **Small objects and ranges** lose nothing and see no change: no allowance drops, a few hundred resent segments a step, and rates within 6% across the three runs, which is the runs' own spread.

With the 5 ms timers, the current defaults:

| Workload | Requests/s | GiB/s | First byte p50 | p90 | p99 | p99.9 |
|---|--:|--:|--:|--:|--:|--:|
| 4-256 KiB objects, 64 connections | 1,383,218 | 79.90 | 0.39 ms | 0.53 ms | 0.68 ms | 0.88 ms |
| 4-256 KiB objects, 256 connections | 1,977,807 | 114.25 | 0.80 ms | 1.94 ms | 4.00 ms | 6.82 ms |
| 4 KiB ranges, 64 connections | 1,836,670 | 7.01 | 0.34 ms | 0.46 ms | 0.59 ms | 0.71 ms |
| 4 KiB ranges, 256 connections | 4,621,169 | 17.63 | 0.52 ms | 0.74 ms | 1.07 ms | 1.62 ms |
| 4 KiB ranges, 1,024 connections | 6,053,848 | 23.09 | 1.43 ms | 2.85 ms | 4.77 ms | 6.62 ms |
| 256 MiB objects, 16 connections | 463 | 115.84 | 1.81 ms | 3.26 ms | 6.01 ms | 9.79 ms |
| 256 MiB objects, 64 connections | 461 | 115.23 | 3.10 ms | 7.10 ms | 13 ms | 19 ms |
| 256 MiB objects, 256 connections | 424 | 105.99 | 3.52 ms | 11 ms | 24 ms | 42 ms |

**The first scale run's slowness did not recur.** With the same layout and Linux's timers, `ab-linux` served 3.9 times the small hits (1,472,009 a second against 373,341) and 1.7 times the 4 KiB ranges at 1,024 connections, with p99 under a millisecond at 64 connections where the first run saw 20 ms. Its large reads held 112.6 GiB/s at 256 connections, where the first run fell to 13.5 GiB/s with 667 timeouts. Every process's event loop ran on time in both runs, and the code differed only in the timers, which `ab-linux` left at Linux's. The first run's hosts are the likeliest difference, through the network between them, but nothing measured shows it: that run predates the report's TCP and network card counters.

### Misses, a profile on AWS, and TLS

`misses`, `plain`, `single`, `plain-fast` and `tls`: the scale test's hardware, one fleet, 32 node processes per host. S3 ran slower this session than in the scale test (30.7 GiB/s for 256 MiB objects at 64 connections, against 54.3), so only figures from one session compare.

Cold reads, through the cache and from S3 directly, on the same keys at 64 connections per client:

| Objects | S3 directly | Through the cache | Cache against S3 |
|---|---|---|--:|
| 4-256 KiB, a million | 11,647/s; first byte p50 46 ms, p99 139 ms | 9,060/s; p50 65 ms, p99 166 ms | 78% |
| 1-32 MiB, 100,000 | 22.3 GiB/s; p50 120 ms | 21.0 GiB/s; p50 126 ms | 94% |
| 256 MiB, 2,048 | 30.7 GiB/s; p50 134 ms | 24.1 GiB/s; p50 148 ms | 79% |
| Parquet tables of 64-512 MiB, 4,000 | 25.8 GiB/s; p50 130 ms | 25.7 GiB/s; p50 150 ms | 100% |

The 1-32 MiB set read again admitted its blocks at 22.6 GiB/s, with first byte 199 ms at p50, and read a third time hit at 41.3 GiB/s, 0.82 ms. A cold object streams through its home as one S3 GET, while the client hosts ran at 2% CPU and the node hosts at 6%, leaving room to parallelize it; `PLAN.md` keeps that for later.

One connection per client, the rate one reader sees:

| Objects | S3 directly | Cache hits |
|---|--:|--:|
| 256 MiB | 68 MiB/s a stream | 1.42 GiB/s a stream, 21 times |
| 1-32 MiB | 38 MiB/s | 677 MiB/s, 18 times |

**The profile.** `loadtest profile` sampled every CPU of a client host and a node host during 4 KiB range hits at 256 connections per client (`plain`). On the client host, the gateway's 64 loops took 59.5% of the CPU: 22.7% in the gateway's own code, 18.7% in the kernel and 17.4% in libc, mostly `malloc`, `free` and copies; the load generator took 28.5%. On the node host, ranking ring members for each placement, `placement::score`, took 10.0% of the host: 192 members, each scored with a hash and a logarithm for every placement a request touched. Two changes followed:

- Rings whose members share one weight rank them by their hashes, which orders them as the scores do; `placement::score` left the node profile (`plain-fast`).
- The server binary allocates with jemalloc.

On one machine, with 32 node processes, a gateway of 8 loops and s3proxy (`target/many`):

| Build | 4 KiB range hits | Gateway CPU a hit | Node CPU a hit | Cold fills |
|---|--:|--:|--:|--:|
| Before | 253,800/s | 35.0 µs | 33.5 µs | |
| Placement by hash | 260,000/s | 34.6 µs | 32.0 µs | 37,800/s |
| And mimalloc | 270,000/s | 32.2 µs | 30.2 µs | 34,300/s |
| And jemalloc | 274,000/s | 31.8 µs | 30.2 µs | 39,000/s |

**TLS at scale** (`tls` against `plain-fast`, kernel TLS on clients' and members' links, before the fix below):

| Workload | Plaintext | TLS |
|---|---|---|
| 256 MiB, 16 connections | 113.6 GiB/s | 110.5 GiB/s; p99 3.3 ms |
| 256 MiB, 64 connections | 115.2 GiB/s; p99 13 ms | 112.4 GiB/s; p99 11 ms |
| 4 KiB ranges, 64 connections | 1,786,185/s; p99 0.59 ms | 1,344,896/s; p99 0.62 ms |
| 4 KiB ranges, 256 connections | 4,613,334/s; p99 1.05 ms | 1,360,202/s; p99 2.6 ms |
| 4 KiB ranges, 1,024 connections | 5,323,049/s (`plain`) | 1,340,077/s; p99 4.3 ms |
| One connection, small hits | 13,109/s; p50 0.66 ms (`plain`) | 10,110/s; p50 0.64 ms |

Large objects lose 2-3% to TLS, since kernel TLS keeps `sendfile` and `splice`. Small requests stopped near 1.35 million a second whatever the connections: the client host's gateway workers took 69% of its CPU, 48% spinning in the kernel on one lock (`osq_lock`). For a kernel TLS client, the gateway handed every body to a worker, even 4 KiB: a duplicated descriptor registered with, and removed from, the one poller all 64 workers share. A body within one TLS record now goes out from the event loop at both ends, the node's `sendfile` and the gateway's write with the head, after the gateway reads the rest of it into memory; encrypting 16 KiB costs microseconds. `PLAN.md` 15F reruns it on AWS.

### The rerun: placement, jemalloc and the TLS fix together

`v-plain` and `v-tls`: one fleet of the scale test's hardware, 32 node processes per host, the same steps in plaintext and with kernel TLS on clients' and members' links.

| Workload | Plaintext | TLS | TLS against plaintext | TLS before the fix (`tls`, another fleet) |
|---|---|---|--:|---|
| One connection, small hits | 13,786/s; p50 0.62 ms | 10,903/s; p50 0.62 ms | 79% | 10,110/s |
| Small hits, 64 connections | 1,392,749/s; p99 0.66 ms | 1,055,998/s; p99 0.71 ms | 76% | 982,007/s |
| 4 KiB ranges, 64 connections | 1,840,982/s; p99 0.57 ms | 1,740,748/s; p99 0.59 ms | 95% | 1,344,896/s |
| 4 KiB ranges, 256 connections | 4,746,566/s; p99 0.98 ms | 4,283,255/s; p99 1.15 ms | 90% | 1,360,202/s |
| 4 KiB ranges, 1,024 connections | 6,426,713/s; p99 4.3 ms | 4,292,706/s; p99 48 ms | 67% | 1,340,077/s |
| 256 MiB, 16 connections | 115.85 GiB/s | 111.21 GiB/s | 96% | 110.45 GiB/s |
| 256 MiB, 64 connections | 115.21 GiB/s; p99 14 ms | 113.86 GiB/s; p99 11 ms | 99% | 112.42 GiB/s |

With small bodies on the event loops, TLS keeps 95% of plaintext's request rate at 64 connections per client and 90% at 256, where it had kept 75% and 30%, and `osq_lock` left the client host's profile. At 1,024 connections TLS held 4.3 million a second, 67%, with the client hosts 70% busy and p99 at 48 ms: a limit still to find. Plaintext's 6.4 million 4 KiB ranges a second at 1,024 connections is the most any run has served.

### A response that starts on its first part

`final`: `v-plain`'s fleet and steps, after the gateway began starting a response once its first part answers rather than once every part of the read-ahead window has. A 256 MiB read asks for its first 64 MiB as four parts from four nodes, so its first byte had waited for the slowest.

| 256 MiB objects | Before (`v-plain`, `single`) | After (`final`) |
|---|---|---|
| 1 connection: first byte p50, p99 | 1.64 ms, 2.70 ms | 1.25 ms, 2.21 ms |
| 16 connections: GiB/s; first byte p50, p99 | 115.85; 1.78 ms, 5.66 ms | 115.81; 1.20 ms, 4.86 ms |
| 64 connections: GiB/s; first byte p50, p99 | 115.21; 3.20 ms, 14 ms | 115.29; 1.72 ms, 13 ms |
| 256 connections: GiB/s; first byte p50, p99 | 105.99; 3.52 ms, 24 ms (`ab-cluster`) | 107.82; 1.73 ms, 22 ms |

First byte fell by a quarter to a half at every concurrency, with throughput unchanged. Small objects and 4 KiB ranges, a single part each, held: 1,392,850 small hits a second with p99 0.66 ms, and 4 KiB ranges at 1,843,060, 4,757,933 and 6,404,878 a second at 64, 256 and 1,024 connections. One connection's first byte stays above a small object's 0.64 ms, since the first part is 16 MiB and its node's answer races three others' bodies; the [two-node experiment](#time-to-first-byte-on-the-same-ec2-hosts) tests a separate first megabyte.

`docs/scale-test.png` draws `final`'s `hits-large-c64` and `ranges-4k-c64`: `loadtest/chart docs/scale-test.png "loadtest/runs/final:hits-large-c64:TITLE" "loadtest/runs/final:ranges-4k-c64:TITLE"`.

### What limits each workload

- **Large objects and small ones of tens of KiB:** the nodes' network cards, at line rate with a core or two to spare on a 200 Gb/s node. More throughput needs more network per node, or more nodes.
- **Requests of a few KiB:** on c6in.8xlarge clients, the client hosts' CPU, where a gateway took 86 µs of a vCPU per request after Phase 13 and shared the host with the load generator. On the scale test's c8in.16xlarge clients, queueing set the limit before any CPU ran out. A node runs its core on one thread, so a host needs several node processes for small requests.
- **Data the page cache doesn't hold:** not measured at line rate. Two drives per m8idn.32xlarge node likely read below its network's rate.
- **Instances on burst credits:** an i4i.4xlarge sends 25 Gb/s for about an hour, then 9.375 Gb/s.

## Time to first byte on the same EC2 hosts

The first comparison used the [smoke dataset](loadtest/plans/smoke.toml) and the timed steps in the [latency plan](loadtest/plans/latency.toml) on two i4i.2xlarge nodes, one 64 GiB cache on each, with one c6in.4xlarge client running its own gateway. All three hosts stayed in one availability zone in us-east-1. These runs use plaintext and full byte verification. The [scale chart](docs/scale-test.png) above covers a separate 192-member fleet. It cannot serve as a control for this experiment.

**What counts as warm.** The first comparison on these same machines showed 1.047 ms versus 1.391 ms at p50 for 256 MiB hits. On the first start with the updated binary, the slot table had no slab identity. The upgraded node processes verified 16,384 existing blocks during that step, including warmup, against zero on the original. Both runs reported 100% block hits. The comparison confounds verification with serving hits.

For a matched comparison we replayed every key before measuring, kept the same generator and changed the server binaries on the same machines. In two alternating pairs, the reviewed revision `6acc08e` and the bounded planner at `cf64147` delivered 2.622 and 2.610 GiB/s respectively, with pooled first-byte p50/p99 of 1.271/8.511 and 1.295/8.703 ms. The 0.344 ms median gap did not repeat. Each timed step had zero origin requests, checksum verifications and NVMe sectors read. The network allowance counters rose on both builds. This test cannot establish whether other instances were faster.

**What the client measures.** The timer includes signing, the sidecar gateway and the node round trip through the first response bytes. The generator checks the entire body before reusing the connection. Object contents and the set of keys stay fixed. Each timed run draws a fresh request order. There are about 200 to 530 measured large responses per 16-connection pass and about 80 per single-connection pass. One slow request can move p99, especially with one connection.

### First bytes on the wire

For the client-facing comparison we used the reviewed revision and the server at `cd20350`. The latter sends up to 8 KiB of resident data before waking a worker for a long plaintext response. The gateway waits for the same validated response head. The node sends body bytes with the head.

The nodes initially sent up to 12 Gb/s each. During the repeat of the original build the five-second samples dropped to about 4.7 Gb/s on both nodes. Small-hit throughput fell from 2.71 to 1.08 GiB/s. We excluded that transition from the matched comparison and ran both builds again on the same hosts. In the later pair, the bulk transfer steps ran at a lower rate. The mixed steps included another short burst after the low-bandwidth 4 KiB tests. The observed rates match the [AWS specifications for i4i.2xlarge](https://docs.aws.amazon.com/ec2/latest/instancetypes/so.html) of 12 Gb/s burst and 4.687 Gb/s baseline. The later burst is consistent with [network credits accumulating below baseline](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-instance-network-bandwidth.html). We did not measure the credit balance.

![Time to first byte from p50 to p99 for 4 KiB reads, 4 KiB reads alongside bulk transfers, and 256 MiB reads. The tables give the measurements for both pairs of runs.](docs/first-byte.svg)

In each table, the two mixed rows share 16 connections. Each connection drew either a 4 KiB range or a whole 256 MiB object with relative weights 128 and 1. Each class has its own histogram. The other rows ran separately. Every timed hit passed full byte verification with zero client errors, zero S3 reads, zero block verifications and zero NVMe sectors read.

#### During the network burst

| Read | Original p50 / p99, ms | Updated p50 / p99, ms | Original rate | Updated rate |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB, 16 connections | 1.255 / 7.775 | 1.143 / 8.383 | 2.603 GiB/s | 2.594 GiB/s |
| 256 MiB, one connection | 0.679 / 1.383 | 0.567 / 1.143 | 1.238 GiB/s | 1.233 GiB/s |
| 4–256 KiB, 64 connections | 0.779 / 3.439 | 0.747 / 3.567 | 46,776/s | 46,741/s |
| 4 KiB range, one connection | 0.246 / 0.329 | 0.233 / 0.325 | 3,899/s | 3,956/s |
| 4 KiB range, 16 connections | 0.297 / 0.411 | 0.291 / 0.395 | 51,943/s | 53,289/s |
| 256 MiB, mixed | 0.739 / 3.567 | 0.663 / 5.407 | 2.613 GiB/s | 2.572 GiB/s |
| 4 KiB range, mixed | 0.591 / 4.383 | 0.579 / 4.255 | 1,236/s | 1,291/s |

A second updated pass before the network rate changed measured 2.538 GiB/s and 1.303/7.999 ms p50/p99 on 256 MiB objects with 16 connections. For one connection it measured 1.298 GiB/s and 0.571/0.923 ms. The original run spanning the change measured 2.450 GiB/s and 1.263/8.703 ms with 16 connections. These results are kept separate from the pair above.

#### After the bulk transfer rate dropped

| Read | Original p50 / p99, ms | Updated p50 / p99, ms | Original rate | Updated rate |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB, 16 connections | 1.039 / 6.591 | 1.135 / 6.079 | 0.991 GiB/s | 0.978 GiB/s |
| 256 MiB, one connection | 0.655 / 1.295 | 0.543 / 1.063 | 1.237 GiB/s | 1.224 GiB/s |
| 4–256 KiB, 64 connections | 0.485 / 7.679 | 0.477 / 7.551 | 18,608/s | 18,655/s |
| 4 KiB range, one connection | 0.250 / 0.337 | 0.246 / 0.297 | 3,767/s | 4,017/s |
| 4 KiB range, 16 connections | 0.289 / 0.405 | 0.291 / 0.393 | 53,164/s | 53,182/s |
| 256 MiB, mixed | 0.731 / 4.991 | 0.627 / 3.919 | 1.869 GiB/s | 1.884 GiB/s |
| 4 KiB range, mixed | 0.599 / 4.255 | 0.531 / 3.711 | 951/s | 933/s |

**What repeated.** For a single 256 MiB reader the updated median improved by 112 µs in both pairs. Its throughput was 0.4% and 1.1% lower. With 16 concurrent readers, p99 for 4 KiB hits was just under 0.4 ms on both updated passes. Mixing those requests with large downloads raised it to 3.71–4.26 ms, even with every block already in memory.

**Where the results disagree.** At 16 connections the first pair improved median latency for large reads while p99 rose by 0.608 ms. In the later pair the median rose by 0.096 ms while p99 fell by 0.512 ms. The bulk-only throughput differences were 0.3% and 1.3% in favor of the original. An improvement in large-read p99 at saturation remains unproven.

### Bare metal and a VM with the same network rating

One `c6in.metal` client ran the gateway throughout. We directed it to one storage node at a time, either `i4i.32xlarge` (VM) or `i4i.metal` (metal). Each node had 128 logical CPUs, 1 TiB RAM, two Intel Xeon Platinum 8375C sockets, a 64 GiB cache on striped local NVMe and a [75 Gb/s network rating](https://docs.aws.amazon.com/ec2/latest/instancetypes/so.html). The hosts ran Linux 7.0.0-1021-aws in one zone. Each storage type had one physical host, so a difference can also reflect placement or the host itself.

In the following tables **Original** is `6acc08e` and **Updated** is `1deed74`, before the [first range with metadata](#bulk-reads-and-queueing) experiment. We used the same client binary, keys and full verification. The VM ran the original build first. Metal ran the update first. Compared with the earlier two-node experiment, this test changed the hardware, number of nodes and step lengths. Compare builds within each row.

The initial 1 GiB fill budget refused 8,444 large blocks on the VM and 9,293 on metal. After restart the first pass through those keys repopulated the doorkeeper. The first timed 256 MiB step on each host still made 659 and 601 S3 requests respectively. We excluded both steps and repeated just those measurements after two passes over the keys at four connections. The [latency plan](loadtest/plans/latency.toml) now does this before timing. All rows shown passed full verification with zero failures, S3 reads, additional checksum checks or cache disk reads.

The bulk, single-reader bulk, small, single-reader range, concurrent range and mixed runs measured 30, 12, 10, 6, 12 and 22 seconds respectively after warmup. The mixed rows share the connection pool as in the earlier tables.

![First-byte p99 on the VM and bare metal with the default CPU idle policy and a 10 µs limit. The tables give medians, p99 and rates, including the home prefix trial below.](docs/host-latency.svg)

#### Default CPU idle settings

| Storage and read | Original p50 / p99, ms | Updated p50 / p99, ms | Original rate | Updated rate |
| --- | ---: | ---: | ---: | ---: |
| VM, 256 MiB, 16 connections | 0.915 / 2.399 | 0.947 / 4.383 | 8.263 GiB/s | 8.608 GiB/s |
| VM, 256 MiB, one connection | 0.635 / 1.959 | 1.079 / 1.783 | 0.657 GiB/s | 1.061 GiB/s |
| VM, 4–256 KiB, 64 connections | 1.431 / 1.743 | 1.399 / 1.703 | 42,939/s | 43,844/s |
| VM, 4 KiB range, one connection | 0.445 / 0.771 | 0.341 / 0.751 | 2,181/s | 2,789/s |
| VM, 4 KiB range, 16 connections | 0.233 / 0.435 | 0.236 / 0.437 | 64,660/s | 64,526/s |
| VM, 256 MiB, mixed | 0.509 / 2.175 | 0.379 / 2.159 | 8.442 GiB/s | 8.501 GiB/s |
| VM, 4 KiB range, mixed | 0.307 / 1.783 | 0.337 / 1.983 | 4,593/s | 4,213/s |
| Metal, 256 MiB, 16 connections | 0.755 / 3.023 | 1.175 / 5.823 | 8.371 GiB/s | 8.602 GiB/s |
| Metal, 256 MiB, one connection | 0.975 / 1.687 | 0.967 / 1.751 | 0.646 GiB/s | 1.055 GiB/s |
| Metal, 4–256 KiB, 64 connections | 2.095 / 2.543 | 1.431 / 1.735 | 29,886/s | 43,354/s |
| Metal, 4 KiB range, one connection | 0.299 / 0.481 | 0.226 / 0.435 | 2,930/s | 3,743/s |
| Metal, 4 KiB range, 16 connections | 0.243 / 0.361 | 0.237 / 0.417 | 61,385/s | 62,160/s |
| Metal, 256 MiB, mixed | 0.523 / 2.143 | 0.351 / 1.703 | 8.508 GiB/s | 8.384 GiB/s |
| Metal, 4 KiB range, mixed | 0.315 / 1.775 | 0.301 / 1.599 | 4,276/s | 4,068/s |

#### Limiting CPU wake-up time

All three hosts reported C6 enabled with a 170 µs exit latency. On each active pair of hosts the test runner held a [Linux CPU latency request](https://docs.kernel.org/admin-guide/pm/cpuidle.html) of 10 µs while the test ran. It released the request by closing the descriptor at the end of each pass. The server leaves the host power policy alone. We reversed the build order on each host for these runs and omitted the small-object step.

| Storage and read | Original p50 / p99, ms | Updated p50 / p99, ms | Original rate | Updated rate |
| --- | ---: | ---: | ---: | ---: |
| VM, 256 MiB, 16 connections | 0.567 / 3.167 | 0.847 / 7.647 | 8.210 GiB/s | 8.619 GiB/s |
| VM, 256 MiB, one connection | 0.619 / 1.011 | 0.519 / 1.271 | 0.639 GiB/s | 1.064 GiB/s |
| VM, 4 KiB range, one connection | 0.135 / 0.251 | 0.131 / 0.242 | 6,895/s | 7,074/s |
| VM, 4 KiB range, 16 connections | 0.194 / 0.293 | 0.186 / 0.283 | 78,879/s | 81,722/s |
| VM, 256 MiB, mixed | 0.319 / 2.023 | 0.329 / 2.287 | 8.429 GiB/s | 8.609 GiB/s |
| VM, 4 KiB range, mixed | 0.240 / 1.903 | 0.269 / 2.447 | 4,247/s | 4,560/s |
| Metal, 256 MiB, 16 connections | 0.731 / 2.735 | 0.975 / 4.287 | 8.476 GiB/s | 8.608 GiB/s |
| Metal, 256 MiB, one connection | 0.639 / 1.351 | 0.619 / 2.495 | 0.656 GiB/s | 0.965 GiB/s |
| Metal, 4 KiB range, one connection | 0.473 / 0.623 | 0.447 / 0.551 | 2,107/s | 2,319/s |
| Metal, 4 KiB range, 16 connections | 0.250 / 0.411 | 0.241 / 0.361 | 58,505/s | 61,500/s |
| Metal, 256 MiB, mixed | 0.385 / 2.175 | 0.419 / 1.895 | 8.451 GiB/s | 8.576 GiB/s |
| Metal, 4 KiB range, mixed | 0.301 / 1.943 | 0.345 / 1.799 | 4,394/s | 4,202/s |

The updated server reached **0.283 ms p99 at 81,722 reads/s on the VM** and **0.361 ms at 61,500 reads/s on metal** for concurrent 4 KiB reads with the idle limit. Adding bulk traffic raised those figures to 2.447 and 1.799 ms. The idle limit helped the isolated 4 KiB workload on this build. It had inconsistent effects with one reader and during bulk transfers. Each combination ran once. The placement of the processes and their interrupts could change on restart.

#### Bulk reads and queueing

The updated build improved 256 MiB throughput with one reader on both hosts. With 16 readers the original already sent more than 8 GiB/s. At the default CPU settings, the update raised throughput by 4.2% on the VM and 2.8% on metal. **First-byte p99 rose by 83% and 93%**. The outbound bandwidth allowance counters increased on both hosts for each build. The regression also appeared on metal with the idle limit. Host differences alone cannot account for it.

On a single-node ring, the original home could serve a known 256 MiB body in one exchange when the gateway lacked metadata. The new bound makes it return metadata first. The gateway can then overlap two 32 MiB ranges. Both revisions already split requests when the gateway had the metadata. During the timed step and its warmup, the ratio of node reads to gateway GETs rose from 4.0 to 8.6 on the VM and from 3.9 to 8.6 on metal.

We tried two alternatives on the single-member ring with default CPU settings. **One range** asks for one 64 MiB range at a time. **Home prefix** returns the first 32 MiB of a known whole-object GET with the metadata, then plans subsequent ranges as usual. Each trial uses matching gateway and storage binaries. We kept the home prefix. Its measurements below come from the prototype, before wire negotiation. The committed server also checks that the gateway explicitly offered room for this range. An older gateway gets the metadata-only response.

| Storage and trial | 16 readers p50 / p99, ms | GiB/s | One reader p50 / p99, ms | GiB/s | Mixed p99, 4 KiB / 256 MiB, ms | Mixed bulk GiB/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| VM, original | 0.915 / 2.399 | 8.263 | 0.635 / 1.959 | 0.657 | 1.783 / 2.175 | 8.442 |
| VM, updated | 0.947 / 4.383 | 8.608 | 1.079 / 1.783 | 1.061 | 1.983 / 2.159 | 8.501 |
| VM, one range | 0.719 / 6.079 | 7.328 | 0.631 / 1.215 | 0.576 | 1.375 / 1.711 | 7.712 |
| VM, home prefix | 0.815 / 2.639 | 8.612 | 0.891 / 1.991 | 1.053 | 1.855 / 2.095 | 8.435 |
| Metal, original | 0.755 / 3.023 | 8.371 | 0.975 / 1.687 | 0.646 | 1.775 / 2.143 | 8.508 |
| Metal, updated | 1.175 / 5.823 | 8.602 | 0.967 / 1.751 | 1.055 | 1.599 / 1.703 | 8.384 |
| Metal, one range | 0.639 / 5.631 | 7.613 | 0.995 / 1.663 | 0.576 | 0.823 / 0.963 | 7.200 |
| Metal, home prefix | 0.987 / 2.431 | 8.615 | 0.771 / 1.967 | 1.033 | 1.671 / 1.927 | 8.466 |

One range improved mixed 4 KiB p99 on both machines. It cut throughput below the original for both one and 16 readers, and its 16-reader bulk p99 was still higher than the original.

The home prefix reduced bulk p99 on both hosts at essentially the same throughput as the updated build. Each 256 MiB GET required eight node reads on both hosts. Compared with the original build, p99 at 16 readers improved on metal but was still 0.240 ms higher on the VM. The single-reader tests completed only 28–52 measured requests each, so their p99 is the slowest request. The server validates the range against the offer and the returned metadata. It retries a short response as a range, preserving the cursor for later bytes.

**How close to line rate?** On metal, the home prefix delivered 74.0 Gb/s of payload for bulk GETs alone on a 75 Gb/s link. At nearly the same rate, first-byte p99 fell from 5.823 ms to 2.431 ms. Saving a round trip helped even at saturation.

**When did both classes meet 1 ms p99?** In the mixed metal step, one range delivered 62.0 Gb/s of combined payload. The first byte arrived in under 1 ms for 79,570 of 79,986 short reads (99.48%) and 639 of 643 large GETs (99.38%). With the home prefix, combined throughput reached 72.9 Gb/s and those shares fell to 92.76% and 89.15%. The NIC's `bw_out_allowance_exceeded` counter was flat in the first case and rose in the second. These two runs changed both scheduling and throughput. They do not establish a safe bandwidth cap. Even at 65.4 Gb/s, the bulk-only one-range trial had 5.631 ms p99.

#### Same offered load

For the original and updated builds, before the home prefix change, we scheduled 30 whole 256 MiB GETs per second (7.5 GiB/s) with up to 16 requests in flight. The VM ran the update first. Metal ran the original first. Each step measured 900 scheduled GETs after six seconds of warmup. Latency starts when the request was due, so it includes any delay in the generator, including timer rounding. Compare the builds within each row. The closed-loop results above start timing at dispatch. Reported throughput includes time to finish the last outstanding requests.

| Storage and read | Original p50 / p99, ms | Updated p50 / p99, ms | Original rate | Updated rate |
| --- | ---: | ---: | ---: | ---: |
| VM, 256 MiB, 16 connections | 1.623 / 176.127 | 1.351 / 3.919 | 7.348 GiB/s | 7.423 GiB/s |
| Metal, 256 MiB, 16 connections | 1.543 / 432.127 | 1.311 / 2.159 | 7.399 GiB/s | 7.415 GiB/s |

All 900 requests per build and host returned HTTP 200 and passed full verification.

The original metal run completed just five of the first 30 measured requests by the end of the first second. With 16 connections, at least nine requests were still waiting to start. The update completed 20 in that second. On the VM, the two builds finished 13 and 19 requests respectively in the first second. The p99 time to finish the full response, measured from the scheduled start, fell from 1,245 to 475 ms on metal and from 1,221 to 453 ms on the VM. The generator adds start delay to latency before recording the histogram, so we cannot subtract that delay from the reported p99. Each build ran once per host at this rate.

**What to expect.** Both hosts showed shorter queues at the same offered load and higher first-byte p99 at the limit of what 16 connections could transfer. The same-host comparisons rule out host variation as the sole explanation for that regression. Preserving first-byte p99 at saturation remains open.

### What helped time to first byte

The [SILK paper](https://www.usenix.org/conference/atc19/presentation/balmau) schedules flushes and compactions by urgency and gives background work spare bandwidth when load is low. In this workload, a short read competes with the rest of another reader’s response on the wire. The warmed workload had no disk reads. Queueing still appeared on the sending nodes. One TCP socket showed a 0.215 ms minimum round trip and 4.45 ms smoothed under load.

We tried several ways to give the first bytes priority. These are exploratory, single-pass results on the two-node fleet. The large-read rows have 16 connections. The right column checks what happens to one reader.

| Trial | p50 / p99, ms | GiB/s | One reader, GiB/s |
| --- | ---: | ---: | ---: |
| First block as a separate request, then open the window | 1.215 / 8.447 | 2.636 | 1.268 |
| Linux BBR on the storage nodes | 1.183 / 5.215 | 2.574 | 1.257 |
| Share a 1,515 MB/s send budget per node | 1.119 / 7.711 | 2.567 | 1.252 |
| Share 1,376 MiB/s per node with 100 µs of slack | 0.687 / 4.095 | 2.506 | 1.070 |
| Cached prefix with Linux Vegas | 1.151 / 5.023 | 2.603 | 0.685 |
| Cached prefix with Linux NV | 1.103 / 5.375 | 2.574 | 0.702 |

The separate first request saved little at p99 and could split a cold range fill. The fixed budget held back a lone reader. Vegas and NV cut the large-read tail in shorter 38-second trials but nearly halved a single reader's throughput. None of these experiments changed the defaults. The server sends the first resident bytes before handing a long plaintext send to a worker. It retains the same range requests, checks the same response head and uses the kernel for both parts. This saves a worker wake-up on the critical path. It cannot move a new response ahead of bytes already queued in the network.

An extra pass turned off adaptive receive moderation and set the receive delay to zero on all three test hosts. The normal runs used adaptive receive moderation with 20 µs configured. The change reduced bulk p99 to 5.28 ms and mixed 4 KiB p99 to 3.42 ms. It cost throughput, particularly with one reader. The repository leaves these host settings alone.

### Real S3 and recovery

A separate smoke run at `cf64147` verified 40,000 small fills, 128 large fills, 60,376 range reads, 7,792 writes and 5,809 requests across a storage process crash and restart. All 114,105 completed without client errors. This exercise used a fresh S3 prefix and preceded the final eviction priority check and cached-prefix change. The local suite covers those changes separately.

## Limits

- **Fills.** A node fills at 3.4 to 4.4 GiB/s, with S3's bodies received on worker threads. The drive's writes trail S3's bodies, so under 32 clients' sustained first reads a 4 GiB fill budget still fills up, and the rest streams from S3 without admission, as the fill budget intends.
- **Fill budget.** The gateway's `read_ahead` limit includes the part it forwards (64 MiB by default). Each node has a separate 256 MiB fill budget. Rounding to whole blocks, shared fills and writes still waiting on durability affect how many misses the budget admits.
- **Slow drive syncs.** The drive takes seconds to sync after heavy writes. A journal thread writes slot records and metadata entries (7I), and readers take a block once its bytes reach the slab file, before the sync (7J), so neither the event loop nor a block's readers wait on a sync. Before them, about a third of scan runs read the hot set at 0.7 to 0.9 GiB/s; in six runs since, it held 2.1 to 4.7 GiB/s.
- **TLS.** Kernel TLS served hits at 7.9 to 8.1 GiB/s against 20.9 to 21.9 in plaintext. The node encrypts toward the gateway, and the gateway decrypts and encrypts again toward the client: 0.66 to 0.71 and 1.22 to 1.25 CPU seconds per GiB. Userspace TLS served 0.9 GiB/s.
