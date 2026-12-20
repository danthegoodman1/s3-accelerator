//! Direct values go through the signed client and cluster protocols.
mod common;

use common::{
    Cluster, Process, Server, data_dir, send, send_for_headers, send_payload, signed, start_origin,
};
use s3_accelerator::http::header;
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::task::LocalSet;

const LOCAL: &str = r#"
[cache_only]
capacity_bytes = 16777216
[cache_only.buckets.scratch]
[cache_only.buckets.brief]
ttl_ms = 500
"#;
const ALL: &str = r#"{ bucket = "*" }"#;
const KEY: &str = "/scratch/a%20b/file";

async fn standalone(dir: &Path, capacity: u64) -> Server {
    let config = LOCAL.replace("16777216", &capacity.to_string());
    Server::start_origins("", dir, ALL, &config, "extents = 1").await
}

async fn put(port: u16, path: &str, bytes: &[u8]) {
    assert_eq!(
        send(port, "PUT", path, "", &[], bytes.to_vec()).await.0,
        200
    );
}

async fn get(port: u16, path: &str) -> (u16, Vec<u8>) {
    send(port, "GET", path, "", &[], vec![]).await
}

#[tokio::test]
async fn direct_values_support_metadata_conditions_ranges_empty_and_delete() {
    LocalSet::new()
        .run_until(async {
            let server = standalone(&data_dir(), 1 << 20).await;
            let port = server.port;
            let (status, body) = get(port, KEY).await;
            assert_eq!(status, 404);
            assert!(String::from_utf8_lossy(&body).contains("NoSuchKey"));
            let extra = [("x-amz-meta-test", "blue"), ("content-type", "text/plain")];
            assert_eq!(
                send(
                    port,
                    "PUT",
                    KEY,
                    "x-id=PutObject",
                    &extra,
                    b"example".to_vec()
                )
                .await
                .0,
                200
            );
            let (status, headers) = send_for_headers(port, "HEAD", KEY, vec![]).await;
            assert_eq!(status, 200);
            assert_eq!(header(&headers, "content-length"), Some("7"));
            assert_eq!(header(&headers, "x-amz-meta-test"), Some("blue"));
            assert_eq!(header(&headers, "content-type"), Some("text/plain"));
            let tag = header(&headers, "etag").unwrap();
            assert_eq!(
                send(port, "GET", KEY, "", &[("if-none-match", tag)], vec![])
                    .await
                    .0,
                304
            );
            assert_eq!(
                send(port, "GET", KEY, "", &[("if-match", "\"bad\"")], vec![])
                    .await
                    .0,
                412
            );
            assert_eq!(
                send(
                    port,
                    "GET",
                    KEY,
                    "",
                    &[("if-match", tag), ("range", "bytes=-3")],
                    vec![]
                )
                .await,
                (206, b"ple".to_vec())
            );
            assert_eq!(
                send(port, "GET", KEY, "", &[("range", "bytes=7-")], vec![])
                    .await
                    .0,
                416
            );
            put(port, KEY, b"").await;
            assert_eq!(get(port, KEY).await, (200, vec![]));
            assert_eq!(
                send(port, "GET", KEY, "", &[("if-match", tag)], vec![])
                    .await
                    .0,
                412
            );
            for _ in 0..2 {
                assert_eq!(send(port, "DELETE", KEY, "", &[], vec![]).await.0, 204);
                assert_eq!(get(port, KEY).await.0, 404);
            }
            assert_eq!(get(port, "/unknown/key").await.0, 404);
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn capacity_evicts_whole_cold_values_and_a_failed_overwrite_leaves_the_old_one() {
    LocalSet::new()
        .run_until(async {
            let server = standalone(&data_dir(), 10).await;
            let port = server.port;
            put(port, KEY, b"first").await;
            put(port, "/scratch/b", b"other").await;
            assert_eq!(get(port, KEY).await.1, b"first");
            put(port, "/scratch/c", b"third").await;
            assert_eq!(get(port, "/scratch/b").await.0, 404);
            assert_eq!(get(port, "/scratch/c").await.1, b"third");
            assert_eq!(send(port, "PUT", KEY, "", &[], vec![0; 11]).await.0, 413);
            assert_eq!(
                send(
                    port,
                    "PUT",
                    KEY,
                    "",
                    &[("x-amz-checksum-crc32", "AAAAAA==")],
                    vec![1]
                )
                .await
                .0,
                400
            );
            assert_eq!(
                send_payload(port, "PUT", KEY, "", &[], vec![2], &"0".repeat(64))
                    .await
                    .0,
                400
            );
            assert_eq!(get(port, KEY).await.1, b"first");
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn a_replacement_evicts_multiple_batches_and_survives_restart() {
    LocalSet::new()
        .run_until(async {
            let dir = data_dir();
            let server = standalone(&dir, 300).await;
            let client = common::Pinned::new(server.port);
            put(server.port, KEY, b"x").await;
            for n in 1..300 {
                let path = format!("/scratch/victim-{n}");
                assert_eq!(client.send("PUT", &path, vec![1]).await.0, 200);
            }
            server.stop().await;

            // The victims also have pending verification state from recovery.
            let server = standalone(&dir, 300).await;
            let body = vec![7; 300];
            put(server.port, KEY, &body).await;
            assert_eq!(get(server.port, KEY).await.1, body);
            assert_eq!(fs::read_dir(dir.join("cache-only")).unwrap().count(), 1);
            server.stop().await;
            let server = standalone(&dir, 300).await;
            assert_eq!(get(server.port, KEY).await.1, body);
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn a_short_put_is_invisible_and_releases_its_staging_budget() {
    LocalSet::new()
        .run_until(async {
            let dir = data_dir();
            let server = standalone(&dir, 4 << 20).await;
            let port = server.port;
            put(port, KEY, b"old").await;
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .unwrap();
            let mut request = format!("PUT {KEY} HTTP/1.1\r\nContent-Length: 4194304\r\n");
            for (name, value) in signed(port, "PUT", KEY, "", &[]) {
                request.push_str(&format!("{name}: {value}\r\n"));
            }
            stream
                .write_all(format!("{request}\r\n").as_bytes())
                .await
                .unwrap();
            stream.write_all(&vec![7; 2 << 20]).await.unwrap();
            let staged = || {
                fs::read_dir(dir.join("cache-only"))
                    .unwrap()
                    .flatten()
                    .any(|item| item.path().extension().is_some_and(|e| e == "upload"))
            };
            common::eventually(staged).await;
            assert_eq!(get(port, KEY).await.1, b"old");
            assert_eq!(send(port, "PUT", KEY, "", &[], vec![1]).await.0, 503);
            drop(stream);
            common::eventually(|| !staged()).await;
            assert_eq!(get(port, KEY).await.1, b"old");
            put(port, KEY, b"new").await;
            assert_eq!(get(port, KEY).await.1, b"new");
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn restart_validates_bytes_and_counts_downtime_toward_ttl() {
    LocalSet::new()
        .run_until(async {
            let dir = data_dir();
            let files = dir.join("cache-only");
            let server = standalone(&dir, 1 << 20).await;
            put(server.port, KEY, b"kept").await;
            put(server.port, "/brief/key", b"expires").await;
            assert_eq!(get(server.port, "/brief/key").await.1, b"expires");
            server.stop().await;
            fs::write(files.join("0.upload"), b"orphan").unwrap();
            tokio::time::sleep(Duration::from_millis(550)).await;
            let server = standalone(&dir, 1 << 20).await;
            assert_eq!(
                send(
                    server.port,
                    "GET",
                    KEY,
                    "",
                    &[("range", "bytes=1-2")],
                    vec![]
                )
                .await,
                (206, b"ep".to_vec())
            );
            assert_eq!(get(server.port, KEY).await.1, b"kept");
            assert_eq!(get(server.port, "/brief/key").await.0, 404);
            assert_eq!(fs::read_dir(&files).unwrap().count(), 1);
            server.stop().await;
            let path = fs::read_dir(&files)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path();
            let mut bytes = fs::read(&path).unwrap();
            bytes[1] ^= 1;
            fs::write(path, bytes).unwrap();
            let server = standalone(&dir, 1 << 20).await;
            assert_eq!(get(server.port, KEY).await.0, 404);
            assert_eq!(fs::read_dir(&files).unwrap().count(), 0);
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn a_mixed_cluster_keeps_the_namespaces_and_grants_separate() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, origin) = start_origin().await;
            let grants = r#"{bucket="scratch"}, {bucket="brief",access="read"}, {bucket="remote"}"#;
            let server = Server::start(origin_port, &data_dir(), grants, LOCAL).await;
            let port = server.port;
            put(port, KEY, b"local").await;
            assert_eq!(get(port, KEY).await.1, b"local");
            assert_eq!(send(port, "PUT", "/brief/k", "", &[], vec![3]).await.0, 403);
            for (method, path, query) in [
                ("GET", "/scratch", "list-type=2"),
                ("POST", KEY, "uploads"),
                ("POST", KEY, "x-accel-purge"),
                ("GET", KEY, "versionId=x"),
                ("PUT", KEY, "uploadId=1&partNumber=1"),
            ] {
                assert_eq!(send(port, method, path, query, &[], vec![]).await.0, 501);
            }
            for (method, option) in [
                ("PUT", ("if-none-match", "*")),
                ("PUT", ("x-amz-server-side-encryption", "AES256")),
                ("PUT", ("x-amz-write-offset-bytes", "5")),
                ("PUT", ("x-amz-checksum-sha1", "abc")),
                ("DELETE", ("if-match", "\"bad\"")),
                ("DELETE", ("x-amz-if-match-size", "12")),
            ] {
                assert_eq!(send(port, method, KEY, "", &[option], vec![]).await.0, 501);
            }
            assert_eq!(get(port, KEY).await.1, b"local");
            assert_eq!(
                send(
                    port,
                    "PUT",
                    "/remote/k",
                    "",
                    &[("x-amz-copy-source", "/scratch/a")],
                    vec![]
                )
                .await
                .0,
                501
            );
            assert_eq!(origin.requests.get(), 0);
            put(port, "/remote/k", b"origin").await;
            assert_eq!(get(port, "/remote/k").await.1, b"origin");
            assert_eq!(origin.requests.get(), 2);
            server.stop().await;
        })
        .await;
}

#[tokio::test]
async fn mixed_processes_grow_the_descriptor_table_before_uploads() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, _) = start_origin().await;
            for limit in [1024, 128] {
                let dir = data_dir();
                let cluster = Cluster::new(&dir, origin_port, "extents=1");
                let start = |config: &Path, name: &str| {
                    let contents = fs::read_to_string(config).unwrap();
                    fs::write(config, format!("{contents}\n{LOCAL}")).unwrap();
                    Process::limited(config, &dir.join(name), limit, limit)
                };
                let node = start(&cluster.node, "node.log");
                common::listening(cluster.node_port).await;
                let gateway = start(&cluster.gateway, "gateway.log");
                common::listening(cluster.gateway_port).await;
                assert_eq!(cluster.get("k").await.0, 200);
                if limit == 1024 {
                    for pid in [node.pid(), gateway.pid()] {
                        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
                        let size = status
                            .lines()
                            .find_map(|line| line.strip_prefix("FDSize:"))
                            .unwrap();
                        assert!(size.trim().parse::<usize>().unwrap() >= 1024);
                        assert!(!Path::new(&format!("/proc/{pid}/fd/1023")).exists());
                    }
                }
            }
        })
        .await;
}

#[tokio::test]
async fn large_values_use_one_home_and_leave_via_sendfile_and_splice() {
    LocalSet::new()
        .run_until(async {
            let dir = data_dir();
            let (origin_port, origin) = start_origin().await;
            let cache = "block_size=65536\nchunk_blocks=2\nextents=2";
            let cluster = Cluster::with_nodes(&dir, origin_port, cache, 3, "", &[]);
            let traced = |config: &Path, name: &str| {
                let contents = fs::read_to_string(config)
                    .unwrap()
                    .replace("grants = [", "grants = [{bucket=\"scratch\"},");
                fs::write(config, format!("{contents}\n{LOCAL}")).unwrap();
                Process::traced(config, &dir.join(name), "sendfile,splice")
            };
            let mut nodes = Vec::new();
            for (id, (port, config)) in cluster.nodes.iter().enumerate() {
                nodes.push(traced(config, &format!("{id}.trace")));
                common::listening(*port).await;
            }
            let gateway = traced(&cluster.gateway, "gateway.trace");
            let port = cluster.gateway_port;
            common::listening(port).await;
            let body = vec![23; 4 << 20];
            put(port, KEY, &body).await;
            let start = common::trace::now();
            assert!(get(port, KEY).await == (200, body.clone()));
            let end = common::trace::now();
            gateway.stop();
            for node in nodes {
                node.stop();
            }
            let mut copies = 0;
            let mut sent = 0;
            for id in 0..3 {
                copies += fs::read_dir(dir.join(format!("disk-{id}/cache-only")))
                    .unwrap()
                    .count();
                sent += common::trace::read_trace(&dir.join(format!("{id}.trace")), start, end)
                    .iter()
                    .filter(|c| c.name == "sendfile" && c.result > 0)
                    .map(|c| c.result)
                    .sum::<i64>();
            }
            let spliced = common::trace::read_trace(&dir.join("gateway.trace"), start, end)
                .iter()
                .filter(|c| {
                    c.name == "splice"
                        && c.result > 0
                        && c.fds().get(1).is_some_and(|fd| fd.contains("<TCP"))
                })
                .map(|c| c.result)
                .sum::<i64>();
            assert_eq!(copies, 1);
            assert_eq!(origin.requests.get(), 0);
            assert_eq!(sent, body.len() as i64);
            assert_eq!(spliced, sent);
        })
        .await;
}

#[tokio::test]
async fn an_open_reader_finishes_the_original_version_after_replacement_and_delete() {
    LocalSet::new()
        .run_until(async {
            let server = standalone(&data_dir(), 16 << 20).await;
            let port = server.port;
            let original = vec![11; 16 << 20];
            put(port, KEY, &original).await;
            let mut request = reqwest::Client::new().get(format!("http://127.0.0.1:{port}{KEY}"));
            for (name, value) in signed(port, "GET", KEY, "", &[]) {
                request = request.header(name, value);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status(), 200);
            put(port, KEY, b"replacement").await;
            assert_eq!(get(port, KEY).await.1, b"replacement");
            assert_eq!(send(port, "DELETE", KEY, "", &[], vec![]).await.0, 204);
            assert_eq!(get(port, KEY).await.0, 404);
            assert!(response.bytes().await.unwrap().as_ref() == original);
            server.stop().await;
        })
        .await;
}

/// No configuration disagreement may turn a disposable PUT into an
/// authoritative S3 write, even if the node has a catch-all origin.
#[tokio::test]
async fn disagreement_about_a_bucket_fails_closed_in_both_directions() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, origin) = start_origin().await;
            for gateway_local in [true, false] {
                let dir = data_dir();
                let cluster = Cluster::new(&dir, origin_port, "extents=1");
                let mut gateway = fs::read_to_string(&cluster.gateway)
                    .unwrap()
                    .replace("grants = [", "grants = [{bucket=\"scratch\"},");
                if gateway_local {
                    gateway.push_str(LOCAL);
                } else {
                    let mut node = fs::read_to_string(&cluster.node).unwrap();
                    node.push_str(LOCAL);
                    fs::write(&cluster.node, node).unwrap();
                }
                fs::write(&cluster.gateway, gateway).unwrap();
                let _node = cluster.start_node().await;
                let _gateway = cluster.start_gateway().await;
                let port = cluster.gateway_port;
                let status = if gateway_local { 503 } else { 404 };
                assert_eq!(
                    send(port, "PUT", KEY, "", &[], b"x".to_vec()).await.0,
                    status
                );
                assert_eq!(get(port, KEY).await.0, status);
                assert_eq!(origin.requests.get(), 0);
            }
        })
        .await;
}

#[test]
fn cache_only_requires_unambiguous_explicit_buckets_and_limits() {
    let example = include_str!("../../../config/cache-only.toml");
    let check = |s: &str| {
        toml::from_str::<s3_accelerator::config::Config>(s)
            .unwrap()
            .check()
    };
    assert!(check(example).is_ok());
    assert!(check(&example.replace("4294967296", "0")).is_err());
    assert!(check(&example.replace("# ttl_ms = 3600000", "ttl_ms = 0")).is_err());
    assert!(check(&format!("{example}\n[cache.buckets.scratch]")).is_err());
    assert!(check(&format!("{example}\n[origins.scratch]\nendpoint='http://127.0.0.1'\nregion='us-east-1'\naccess_key_id='k'\nsecret_access_key='s'")).is_err());
    assert!(check(&example.replace("buckets.scratch", "buckets.'*'")).is_err());
}
