# Benchmarks

We measured [warm EC2 reads](#warm-reads-on-ec2), [local hits](#local-time-to-first-byte) and [core operations](#bounded-planning-and-recovery) with release builds on December 13, 2026. The [archive](#earlier-benchmark-runs) includes the 192-member scale test.

## Cache-only buckets

On December 20, 2026, one local storage node and one gateway served a cache-only bucket without an origin. The benchmark ran them as separate processes, with the client on the same host. All three shared CPUs 0–7 of an Intel Core Ultra 9 285 with 125 GiB of RAM, a Micron MTFDKBA2T0TGD-2BK15ABLT NVMe drive and Linux 7.0.0-48-generic. Connections used plaintext on loopback. Each request used SigV4 with `UNSIGNED-PAYLOAD`. The node still computed SHA-256 and CRC32 for each PUT.

Each row shows the median across five initial release runs, with the full throughput range. Time starts when the client sends the request and ends at the first response byte. For a PUT that includes the upload and atomic publication. The node does not sync each PUT to stable storage.

| Operation | Clients | Requests per run | GiB/s | Min–max GiB/s | p50, ms | p99, ms |
|---|---:|---:|---:|---:|---:|---:|
| PUT 64 MiB | 32 | 64 | 5.06 | 5.03–5.53 | 344.59 | 658.30 |
| GET 64 MiB, page cache | 32 | 512 | 28.87 | 28.43–29.46 | 2.77 | 7.09 |
| GET 64 MiB, page cache | 1 | 512 | 10.82 | 10.66–11.35 | 0.52 | 1.06 |
| GET 64 MiB, drive | 32 | 64 | 5.69 | 3.36–6.11 | 1.15 | 4.45 |
| GET 64 KiB range | 32 | 5,000 | 7.11 | 6.80–7.30 | 0.20 | 0.85 |
| GET 64 KiB range | 1 | 1,000 | 0.19 | 0.11–0.42 | 0.22 | 1.02 |

The benchmark writes 4 GiB of distinct objects, reads all 64 back, then repeatedly reads 32 of them. Before the drive test it syncs each file and requests page eviction with `POSIX_FADV_DONTNEED`. The kernel reported a median 3.99 GiB of drive reads for 4 GiB served. The client checks lengths and samples body bytes. The benchmark fails if the S3 stand-in receives a single request.

After batching evictions, we repeated the same test three times on `afaef44`. Median throughput in GiB/s was **5.13 for PUTs** (5.10–5.16), **29.13 for warm GETs** (28.52–29.38) and **6.09 for NVMe reads** (6.00–6.25). The README quotes this repeat.

To reproduce one run, use an empty benchmark directory on the drive being tested. The benchmark recreates its workload subdirectory.

```console
cargo build --release -p s3-accelerator -p s3-accelerator-bench
taskset -c 0-7 target/release/s3-accelerator-bench --dir target/bench --only cache-only --clients 32 --scale 0.25 --hit-passes 16
```

### S3-backed comparison

We kept a release build of `d08b2e5` and used the same benchmark client for both servers. For local S3-backed tests, replace `--only cache-only` above with `--only hits` and select each binary with `--server PATH`. The S3 stand-in waits 20 ms per request. Both servers used immutable objects, admission on first read, a 4 GiB fill budget and no cache-only configuration.

In the first five runs per build, interleaved with the cache-only runs, median warm throughput was 27.00 GiB/s before and 26.67 GiB/s after. First reads fell from 3.36 to 2.36 GiB/s. Three runs of the new build took 3–11 seconds after the client finished before the benchmark could start measuring hits. It normally takes about 0.6 seconds to observe the end of fills and half a second without writes.

We repeated the comparison without cache-only runs, reversing the order of the two builds for each of six pairs. The last pair saw **both** servers spend about 11 seconds settling. The table gives medians and full ranges in GiB/s.

| S3-backed operation | Before | With cache-only support |
|---|---:|---:|
| First reads including fills | 3.28 (2.10–3.52) | 3.21 (2.38–3.53) |
| Page cache, 32 clients | 26.61 (21.20–26.95) | 26.30 (21.07–27.26) |
| Page cache, 1 client | 10.62 (3.19–11.01) | 10.64 (3.18–10.79) |
| Drive, 32 clients | 2.63 (1.65–2.88) | 2.96 (1.93–4.05) |
| 64 KiB ranges, 32 clients | 5.58 (4.90–5.68) | 5.47 (4.90–5.59) |
| 64 KiB ranges, 1 client | 1.08 (0.74–1.22) | 0.94 (0.83–1.32) |

The median p99 for 32-client warm reads was 7.58 ms before and 7.79 ms after. For 64 KiB ranges it was 0.52 and 0.63 ms. Small differences and tail latencies deserve checking on the target hardware. These runs do not establish a performance guarantee, especially when two workloads compete for the same drive.

After tightening write validation and keeping cache-only upload state out of S3 connections, we checked the release build at `9130440` in four more alternating pairs. Using `--scale 0.125 --hit-passes 32` reduced the fill to 2 GiB and doubled the warm sample to 1,024 requests per run. Median throughput for 32 clients went from 2.91 to 3.13 GiB/s on fills, 25.98 to 25.84 GiB/s on warm GETs, 5.70 to 5.56 GiB/s from the drive and 5.12 to 5.02 GiB/s on ranges. A separate repeat of the original cache-only workload on this build measured 4.78 GiB/s on PUTs, 30.07 GiB/s on warm GETs and 3.22 GiB/s from the drive.

### S3 reads during cache-only writes

Can a node keep serving S3 hits when one PUT evicts 100,000 other objects? We ran the same gateway, node and client setup on CPUs 0–7. The client warmed one immutable 1 MiB S3 object from the local stand-in, then continuously read its first 4 KiB over 4 or 32 connections. Each phase began with warm connections. No requests reached the origin after warmup.

1. Read for two seconds without writes.
2. Keep reading while eight writers PUT 100,000 distinct 4 KiB values into a separate cache-only bucket.
3. Keep reading through one 409,600,000-byte PUT. Its body fills the cache-only budget and displaces all 100,000 values.

The original build (`9130440`) selected all victims in one pass. The updated build yields after at most 128 victims and prepares space for 1,024 file descriptors at startup when cache-only buckets are configured. Both builds support direct PUTs. The same client ran five pairs per reader count, reversing the order after each pair.

Times measure the first response byte. Each row reports medians across five runs, including the median of each run’s slowest read. The last column counts slow reads across all five runs.

| Readers | Concurrent work | Build | Reads/s | p99, ms | p99.9, ms | Max, ms | Reads over 10 ms |
|---:|---|---|---:|---:|---:|---:|---:|
| 4 | None | Original | 139,840 | 0.05 | 0.12 | 0.90 | 0 |
| 4 | None | Updated | 140,314 | 0.05 | 0.11 | 0.90 | 0 |
| 4 | Small PUTs | Original | 79,212 | 0.09 | 0.12 | 0.59 | 0 |
| 4 | Small PUTs | Updated | 79,033 | 0.09 | 0.12 | 0.66 | 0 |
| 4 | Evicting PUT | Original | 127,312 | 0.10 | 0.47 | 21.71 | 20 |
| 4 | Evicting PUT | Updated | 125,995 | 0.10 | 0.44 | 0.89 | 0 |
| 32 | None | Original | 182,373 | 0.21 | 0.46 | 3.83 | 0 |
| 32 | None | Updated | 181,155 | 0.21 | 0.52 | 2.19 | 0 |
| 32 | Small PUTs | Original | 165,200 | 0.23 | 0.45 | 15.00 | 160 |
| 32 | Small PUTs | Updated | 164,564 | 0.23 | 0.42 | 4.06 | 0 |
| 32 | Evicting PUT | Original | 164,783 | 0.54 | 2.20 | 22.30 | 160 |
| 32 | Evicting PUT | Updated | 166,511 | 0.49 | 1.19 | 3.92 | 0 |

With 32 readers, 320 of 12,389,120 reads took over 10 ms during the two write phases on the original build. On the updated build, **none of 12,624,398 reads exceeded 10 ms**. The eviction pause was easy to miss at p99. The slowest read during eviction ranged from 20.83 to 23.63 ms across the original runs and 3.61 to 4.25 ms across the updated runs.

The median eviction phase took longer, from 0.767 to 0.914 seconds with 32 readers and from 0.737 to 0.748 seconds with four. While the node yields to S3 work, new cache-only opens and publications wait until all batches finish.

The first burst of small writes exposed a second pause. With batching alone, 143 of 12,129,491 reads exceeded 10 ms in five 32-reader runs. In five diagnostic runs with a longer 15-second read-only phase, all timed reads in that phase took less than 10 ms. While the first uploads opened sockets and staging files, Linux showed threads blocked in `expand_files` and `__wait_rcu_gp`. In one run `/proc/PID/status` showed the gateway’s descriptor table grow from 128 to 256 slots and the node’s from 64 to 128. Three control runs that started both processes with 256 slots saw no reads over 10 ms during small writes.

The updated server briefly duplicates an existing listener at startup to grow the table. It closes the duplicate immediately and leaves the process limits unchanged. Larger bursts can still trigger another expansion. The throughput cost of sharing CPUs and storage remains visible, especially with four readers.

To reproduce, use the release build above. Pass `--server PATH` to select a different build.

```console
taskset -c 0-7 target/release/s3-accelerator-bench --dir target/bench --only mixed --clients 4 --scale 1
taskset -c 0-7 target/release/s3-accelerator-bench --dir target/bench --only mixed --clients 32 --scale 1
```

### S3-only checks after batching

We ran the standard `--only hits --clients 32 --scale 0.125 --hit-passes 32` workload in four alternating pairs with no cache-only configuration. Each build filled 2 GiB from the local S3 stand-in and served 1,024 warm reads of 64 MiB per run. The table shows median throughput in GiB/s on the same eight CPUs.

| Workload | Main (`d08b2e5`) | Updated (`afaef44`) |
|---|---:|---:|
| First reads including fills | 3.12 | 3.11 |
| Page cache, 32 clients | 25.72 | 25.61 |
| Drive, 32 clients | 5.71 | 5.60 |
| 64 KiB ranges, 32 clients | 5.02 | 5.02 |
| 64 KiB ranges, 1 client | 1.03 | 0.94 |

The single-client range test lasts only about 60 ms. In six more pairs we used a diagnostic client that read 50,000 ranges per client count from the warm 2 GiB set. At one client, both builds delivered 1.57 GiB/s with 0.06 ms p99. At 32 clients, throughput went from 6.98 to 7.01 GiB/s and p99 from 0.70 to 0.75 ms.

Cold fills varied more. During setup for those six pairs, median fill throughput was 3.07 GiB/s on main and 2.13 GiB/s on the updated build. To isolate this phase, we shortened the benchmark to the initial 32 fills and one reread of each object, restarting with an empty cache each time.

| First reads including fills | Main, median (range) GiB/s | Updated, median (range) GiB/s |
|---|---:|---:|
| 26 back-to-back pairs | 2.64 (1.99–3.25) | 2.36 (1.99–3.30) |
| 6 pairs with six seconds before each run | 3.03 (2.41–3.36) | 3.10 (2.02–3.31) |

We alternated build order in the first ten pairs, then randomized it with each build going first equally often. During the back-to-back runs, sampling Linux thread wait channels found storage workers in `rq_qos_wait` on both builds. The median wait from the end of the client transfer until the benchmark observed completed fills and half a second without writes rose from 0.61 to 1.01 seconds. Preparing the descriptor table in S3-only processes in a separate experiment did not close the gap.

Finally, in four alternating pairs we left the node and gateway running for four rounds of 32 new 64 MiB objects, waiting for fills to settle between rounds. The first round measured 3.13 GiB/s on main and 2.42 GiB/s on the updated build. Across the 12 later rounds per build, median throughput was 3.21 GiB/s on main and 3.39 GiB/s on the updated build. Every round fetched 2 GiB from the stand-in. The cause of the slower empty-cache results remains uncertain. Deployments that frequently start with an empty cache should check fill throughput on their own storage.

### AWS S3 control

During development we also read eight 4 MiB objects from a temporary private S3 bucket in `us-east-1` through a local gateway and node in one process. One client read each object in order, then read all eight again. Four runs per build alternated which build came first, each with an empty cache. The new build also had an unused cache-only bucket configured. All 128 responses matched the original bytes. The node counted eight S3 requests per run, all on the first pass.

| Median over 32 GETs per build | Before | With cache-only support |
|---|---:|---:|
| Cold, response headers | 89.040 ms | 87.571 ms |
| Cold, complete object | 910.147 ms | 913.667 ms |
| Warm, response headers | 0.594 ms | 0.563 ms |
| Warm, complete object | 1.332 ms | 1.276 ms |

These are client timings across a WAN to S3. They include connection setup on the first GET. The [EC2 measurements](#warm-reads-on-ec2) below used different machines and workloads.

## Warm reads on EC2

One storage node delivered **74.4 Gb/s of payload** on a 75 Gb/s link with 16 concurrent 256 MiB GETs. The first response bytes arrived in **3.919 ms at p99**. The node’s outbound bandwidth allowance counter rose during both the bulk and mixed runs. With the default host settings, 4 KiB reads alone took 1.767 ms at p99 with 16 connections. The [CPU idle latency test](#cpu-idle-latency) used the same hosts and server binary.

![Warm reads on one storage node. With 16 connections, p99 was 1.767 ms for 4 KiB ranges alone and 2.575 ms alongside 256 MiB GETs.](docs/first-byte.svg)

| Read | Connections | Responses | Rate | p50, ms | p99, ms | Under 1 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB range | 1 | 8,228 | 823/s | 1.207 | 1.647 | 21.72% |
| 4 KiB range | 16 | 225,798 | 15,052/s | 1.079 | 1.767 | 39.49% |
| 4–256 KiB object | 64 | 708,751 | 35,428/s | 1.751 | 2.863 | 4.63% |
| 256 MiB object | 1 | 68 | 1.061 GiB/s | 1.471 | 2.548 | 1.47% |
| 256 MiB object | 16 | 1,741 | 8.663 GiB/s | 1.839 | 3.919 | 4.65% |
| 4 KiB range, mixed | 16 shared | 130,639 | 4,050/s | 1.223 | 2.575 | 28.44% |
| 256 MiB object, mixed | 16 shared | 1,001 | 7.758 GiB/s | 1.311 | 2.655 | 21.98% |

**Workload.** The [latency plan](loadtest/plans/latency.toml) reads 64 objects of 256 MiB and 20,000 objects with sizes distributed log-uniformly from 4 to 256 KiB. A range reads 4 KiB of a large object. The mixed step chooses between a range and a whole large object with weights of 128 to 1. The last two rows share 16 connections and delivered 66.8 Gb/s combined.

**Timing.** Each connection sends its next request after checking the full response. The client times signing, the sidecar gateway and the node round trip through the first response bytes. The table excludes warmup. Each step ran once to completion. With only 68 single-connection bulk reads, p99 is the slowest request.

**Cache state.** All 1,076,226 timed responses passed byte verification. The timed steps had 100% block hits, zero S3 reads, zero first-use checksum checks and zero sectors read from the cache device. The two passes over large objects before timing still needed 527 S3 reads after the initial fills.

**Setup.** The test used one `i4i.32xlarge` storage node and one `c6in.32xlarge` client running the gateway in the same zone in us-east-1. Both ran Linux 7.0.0-1021-aws with the default CPU idle policy. The node used a 64 GiB cache on striped local NVMe, 1 MiB blocks and a 1 GiB fill budget. The gateway used a 64 MiB read window. Both links used plaintext. [Reproduce the run](loadtest/README.md#measure-warm-reads) on a fresh cluster.

**Repeat after restart.** With the same host settings and another warmup, small objects reached 40,086 requests/s at 2.639 ms p99. The 4 KiB ranges measured 821/s at 1.647 ms p99 for one connection and 14,707/s at 1.799 ms p99 for 16. These repeats are separate from the full run above.

### CPU idle latency

On the same two hosts, the same release served **42,446 reads/s at 0.451 ms p99** for 4 KiB ranges when both hosts requested a 10 µs CPU idle exit latency limit. Mixing those reads with 256 MiB downloads put range p99 at **2.431 ms** with 74.0 Gb/s of combined payload. Bulk reads alone delivered 74.2 Gb/s.

| Read | Connections | Responses | Rate | p50, ms | p99, ms | Under 1 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB range | 1 | 18,507 | 1,851/s | 0.539 | 0.647 | 99.98% |
| 4 KiB range | 16 | 636,703 | 42,446/s | 0.371 | 0.451 | 99.99% |
| 256 MiB object | 16 | 1,739 | 8.642 GiB/s | 0.807 | 2.639 | 62.74% |
| 4 KiB range, mixed | 16 shared | 146,246 | 4,533/s | 0.511 | 2.431 | 87.77% |
| 256 MiB object, mixed | 16 shared | 1,109 | 8.593 GiB/s | 0.579 | 2.399 | 85.93% |

The test runner held a [Linux CPU latency request](https://docs.kernel.org/admin-guide/pm/cpuidle.html#power-management-quality-of-service-for-cpus) on each host. It wrote 10 as a signed 32-bit binary integer to `/dev/cpu_dma_latency`, kept both descriptors open through the measured steps and closed them afterward. This host-wide setting can restrict power saving. The server leaves it alone. We ran these steps once on the warmed cache, with full verification and no S3 reads, disk reads or first-use checks.

## Local time to first byte

The [local benchmark](crates/bench) runs a gateway, a storage node and the clients on one machine. Its S3 stand-in waits 20 ms per request. The clients time the first response bytes. The stand-in counts origin bytes and Linux reports drive reads in `/proc/diskstats`.

Throughput, p50 and p99 are medians across nine runs. The last column gives the lowest and highest p99. A page-cache run reads the same 32 objects 32 times for 1,024 responses. A drive run drops the slab file from the page cache and reads 64 objects once each, so its p99 is the slowest response. Every row had zero origin traffic. Only the drive row read bytes from NVMe.

| Read | Readers | Requests per run | GiB/s | p50, ms | p99, ms | Range of p99, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 KiB range | 1 | 1,000 | 1.50 | 0.03 | 0.05 | 0.04–0.06 |
| 64 KiB range | 32 | 5,000 | 5.66 | 0.32 | 0.38 | 0.36–0.41 |
| 64 MiB, page cache | 1 | 1,024 | 13.15 | 0.08 | 0.17 | 0.16–0.20 |
| 64 MiB, page cache | 32 | 1,024 | 25.42 | 4.19 | 10.05 | 9.13–42.61 |
| 64 MiB, drive | 32 | 64 | 5.51 | 0.43 | 3.39 | 0.82–4.60 |

The local tests used an Intel Core Ultra 9 285 with 125 GiB RAM, a Micron MTFDKBA2T0TGD NVMe drive, Linux 7.0.0-38-generic and Rust 1.98.0. The processes shared eight logical CPUs and ran under a temporary user with enough quota for 256 KiB pipes.

```console
cargo build --release --locked -p s3-accelerator -p s3-accelerator-bench
taskset -c 0-7 target/release/s3-accelerator-bench --only hits --clients 32 --scale 0.25 --hit-passes 32
```

The benchmark waits for fills to finish and writes to stop for half a second between workloads. Omit `--only hits` to include the other workloads. Use `--metadata on` for the reference metadata service or `--scrape-ms MS` to scrape each process during a run.

## Bounded planning and recovery

The [scaling example](crates/server/examples/scaling.rs) times core operations on one CPU using synthetic response heads and slot records. For a cold GET, the example starts the clock when the origin head arrives and stops it when the first decision returns. Further batches run as the body arrives. This isolates planning from transport, payloads and disk I/O.

![Time per operation for three input sizes, with separate scales for the six operations. Exact values follow.](docs/core-scaling.svg)

| Operation | Inputs, in order | Median times, in order |
| --- | --- | --- |
| Start a cold GET, 192 members | 1, 64, 1,024 GiB | 3.36, 2.38, 2.22 µs |
| Resume after 1 MiB, three members | 1, 64, 1,024 GiB | 0.973, 0.874, 0.838 µs |
| Record distinct writes in one window | 4,000, 8,000, 16,000 keys | 1.46, 2.93, 5.72 ms |
| Rebuild a full index | 16,384, 32,768, 65,536 extents | 3.53, 7.35, 15.33 ms |
| Rebuild with mixed sizes, one in eight occupied | 16,384, 32,768, 65,536 extents | 0.704, 1.456, 3.532 ms |
| First tick after fallback, 192 members | 16,384, 32,768, 65,536 blocks | 0.283, 0.284, 0.290 ms |

- **Read planning.** At both 1 GiB and 1 TiB the [allocation test](crates/core/tests/memory.rs) counted 11,756 heap bytes with one member, 11,720 with three and 9,156 on resume with three. A stalled 1 GiB download requested exactly 64 MiB, including the part being forwarded. Each node has a separate fill budget, 256 MiB by default.
- **Recovery.** The benchmark includes index and free-list construction. A separate [process test](crates/server/tests/metrics.rs) served 13–14 pairs of HTTP probes to `/healthz` and `/readyz` while recovering 65,536 records on the startup worker. Across three restarts the median of the slowest pairs was 6.10 ms.
- **Resize.** The benchmark skips directly to fallback expiry. Each tick checks at most 1,024 blocks. The rest of the scan takes more ticks, and admission can wait to preserve eviction priority.

The table takes the median of three invocations on the same local machine. Each invocation reports the median of five fresh instances per input.

```console
taskset -c 2 cargo run --release --locked -p s3-accelerator --example scaling
cargo test --locked -p s3-accelerator-core --test memory -- --nocapture
cargo test --release --locked -p s3-accelerator --test metrics health_probes_during_a_dense_restart -- --nocapture
```

## Earlier benchmark runs

<details>
<summary>Historical local workloads, profiles, storage layout and EC2 scale tests</summary>

These runs used earlier revisions and different test machines. The sections below describe those runs and their limits.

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

First byte fell by a quarter to a half at every concurrency, with throughput unchanged. Small objects and 4 KiB ranges each needed only one part. Small hits reached 1,392,850 per second with p99 of 0.66 ms. The cluster served 1,843,060, 4,757,933 and 6,404,878 ranges per second at 64, 256 and 1,024 connections. With a single reader the first 16 MiB part competed with three other bodies.

`docs/scale-test.png` draws `final`'s `hits-large-c64` and `ranges-4k-c64`: `loadtest/chart docs/scale-test.png "loadtest/runs/final:hits-large-c64:TITLE" "loadtest/runs/final:ranges-4k-c64:TITLE"`.

### What limits each workload

- **Large objects and small ones of tens of KiB:** the nodes' network cards, at line rate with a core or two to spare on a 200 Gb/s node. More throughput needs more network per node, or more nodes.
- **Requests of a few KiB:** on c6in.8xlarge clients, the client hosts' CPU, where a gateway took 86 µs of a vCPU per request after Phase 13 and shared the host with the load generator. On the scale test's c8in.16xlarge clients, queueing set the limit before any CPU ran out. A node runs its core on one thread, so a host needs several node processes for small requests.
- **Data the page cache doesn't hold:** not measured at line rate. Two drives per m8idn.32xlarge node likely read below its network's rate.
- **Instances on burst credits:** an i4i.4xlarge sends 25 Gb/s for about an hour, then 9.375 Gb/s.

## Limits

- **Fills.** A node fills at 3.4 to 4.4 GiB/s, with S3's bodies received on worker threads. The drive's writes trail S3's bodies, so under 32 clients' sustained first reads a 4 GiB fill budget still fills up, and the rest streams from S3 without admission, as the fill budget intends.
- **Fill budget.** The gateway's `read_ahead` limit includes the part it forwards (64 MiB by default). Each node has a separate 256 MiB fill budget. Rounding to whole blocks, shared fills and writes still waiting on durability affect how many misses the budget admits.
- **Slow drive syncs.** The drive takes seconds to sync after heavy writes. A journal thread writes slot records and metadata entries (7I), and readers take a block once its bytes reach the slab file, before the sync (7J), so neither the event loop nor a block's readers wait on a sync. Before them, about a third of scan runs read the hot set at 0.7 to 0.9 GiB/s; in six runs since, it held 2.1 to 4.7 GiB/s.
- **TLS.** Kernel TLS served hits at 7.9 to 8.1 GiB/s against 20.9 to 21.9 in plaintext. The node encrypts toward the gateway, and the gateway decrypts and encrypts again toward the client: 0.66 to 0.71 and 1.22 to 1.25 CPU seconds per GiB. Userspace TLS served 0.9 GiB/s.

</details>
