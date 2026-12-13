//! A node keeps its blocks and immutable-bucket metadata across restarts.

mod common;

use common::{Server, data_dir, object, send, start_origin};
use s3_accelerator::disk::{RECORD_SIZE, decode_record};
use std::os::unix::fs::FileExt;
use std::path::Path;
use tokio::task::LocalSet;

const IMMUTABLE: &str = "[cache.buckets.bucket]\nimmutable = true\nadmit_on_first_read = true";
const GRANTS: &str = r#"{ bucket = "bucket" }"#;

async fn get(server: &Server) -> (u16, Vec<u8>) {
    send(server.port, "GET", "/bucket/k", "", &[], Vec::new()).await
}

/// Reads the object twice, the second time from the cache.
/// Reads the object twice, then waits until its five blocks are recorded,
/// which the second read may outrun: it reads the blocks once written,
/// before they are durable.
async fn warm(server: &Server, origin: &common::Origin, dir: &std::path::Path) {
    assert_eq!(get(server).await, (200, object()));
    assert_eq!(get(server).await, (200, object()));
    assert_eq!(origin.requests.get(), 1);
    common::wait_recorded(&dir.join("slots"), 5).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_clean_restart_keeps_the_cache_warm() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, origin) = start_origin().await;
            let dir = data_dir();
            let server = Server::start(origin_port, &dir, GRANTS, IMMUTABLE).await;
            warm(&server, &origin, &dir).await;
            server.stop().await;
            for _ in 0..2 {
                let server = Server::start(origin_port, &dir, GRANTS, IMMUTABLE).await;
                assert_eq!(get(&server).await, (200, object()));
                assert_eq!(origin.requests.get(), 1);
                server.stop().await;
            }
        })
        .await;
}

/// A clean shutdown rewrites the metadata file least recently used first,
/// so a restart keeps the metadata the node used last: here, one it served
/// from memory after fetching it.
#[tokio::test(flavor = "current_thread")]
async fn a_clean_restart_keeps_the_most_recently_used_metadata() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, origin) = start_origin().await;
            let dir = data_dir();
            let cache = "block_size = 65536\nextent_size = 1048576\nextents = 8\n\
                         metadata_capacity = 4\ngateway_metadata_capacity = 1";
            let start = || Server::start_with(origin_port, &dir, GRANTS, IMMUTABLE, cache);
            let head = |server: &Server, index: usize| {
                let (port, path) = (server.port, format!("/bucket/k{index}"));
                async move { send(port, "HEAD", &path, "", &[], Vec::new()).await.0 }
            };
            let server = start().await;
            for index in 0..20 {
                assert_eq!(head(&server, index).await, 200);
            }
            // The node holds k16 to k19; k16, served again, is used after
            // k19, and k20 then takes k17's place.
            let fetched = origin.requests.get();
            assert_eq!(head(&server, 16).await, 200);
            assert_eq!(origin.requests.get(), fetched);
            assert_eq!(head(&server, 20).await, 200);
            server.stop().await;
            let server = start().await;
            let fetched = origin.requests.get();
            assert_eq!(head(&server, 16).await, 200);
            assert_eq!(origin.requests.get(), fetched);
            server.stop().await;
        })
        .await;
}

/// After a crash the node verifies each block before serving it. Blocks
/// that pass come from the disk; one damaged block comes from S3 again.
#[tokio::test(flavor = "current_thread")]
async fn a_crash_restart_verifies_blocks_before_serving_them() {
    LocalSet::new()
        .run_until(async {
            let (origin_port, origin) = start_origin().await;
            let dir = data_dir();
            let server = Server::start(origin_port, &dir, GRANTS, IMMUTABLE).await;
            warm(&server, &origin, &dir).await;
            server.crash();
            let server = Server::start(origin_port, &dir, GRANTS, IMMUTABLE).await;
            assert_eq!(get(&server).await, (200, object()));
            assert_eq!(origin.requests.get(), 1);
            server.crash();
            damage_a_block(&dir);
            let server = Server::start(origin_port, &dir, GRANTS, IMMUTABLE).await;
            assert_eq!(get(&server).await, (200, object()));
            assert_eq!(origin.requests.get(), 2);
            assert_eq!(get(&server).await, (200, object()));
            assert_eq!(origin.requests.get(), 2);
        })
        .await;
}

/// Flips a byte of the block the slot table records first.
fn damage_a_block(dir: &Path) {
    let table = std::fs::read(dir.join("slots")).unwrap();
    let (records, _) = table[4096..].as_chunks::<{ RECORD_SIZE as usize }>();
    let index = records
        .iter()
        .enumerate()
        .find_map(|(index, record)| decode_record(record).map(|_| index))
        .expect("a recorded block");
    // Slots are 4 KiB apart, the default smallest size.
    let offset = index as u64 * 4096;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(dir.join("slabs"))
        .unwrap();
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset).unwrap();
    file.write_all_at(&[!byte[0]], offset).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_clean_mark_cannot_vouch_for_missing_or_replaced_bytes() {
    LocalSet::new()
        .run_until(async {
            for change in ["missing", "truncated", "replaced"] {
                let (port, origin) = start_origin().await;
                let dir = data_dir();
                let server = Server::start(port, &dir, GRANTS, IMMUTABLE).await;
                warm(&server, &origin, &dir).await;
                server.stop().await;
                let path = dir.join("slabs");
                let len = path.metadata().unwrap().len();
                match change {
                    "missing" => std::fs::remove_file(&path).unwrap(),
                    "truncated" => std::fs::File::options()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .set_len(1)
                        .unwrap(),
                    "replaced" => {
                        std::fs::rename(&path, dir.join("old")).unwrap();
                        std::fs::File::create(&path).unwrap().set_len(len).unwrap();
                    }
                    _ => unreachable!(),
                }
                let server = Server::start(port, &dir, GRANTS, IMMUTABLE).await;
                let (status, body) = get(&server).await;
                assert_eq!(status, 200);
                assert!(body == object(), "{change}");
                assert!(origin.requests.get() > 1, "{change}");
                server.stop().await;
            }
        })
        .await;
}

/// A capacity-one immutable store schedules a rewrite. Keep local tasks
/// paused so an out-of-journal rewrite cannot flush the purge by accident.
#[tokio::test(flavor = "current_thread")]
async fn a_purge_during_rewrite_survives_a_crash() {
    use s3_accelerator::{
        config::{Config, TcpConfig},
        disk::Disk,
        metrics::Metrics,
        node_engine::NodeEngine,
        origin::client,
        origins::Origins,
        peers::Peers,
    };
    use s3_accelerator_core::{
        node::{Meta, Node},
        placement::NodeId,
        s3::{ETag, ObjectKey},
    };
    use std::{rc::Rc, sync::Arc};

    let dir = data_dir();
    let cfg: Config = toml::from_str(
        r#"
        [cluster]
        secret = "test"
        nodes = [{id = 0, address = "127.0.0.1:9100"}]
        [cache]
        extents=1
        metadata_capacity=1
        [cache.default_policy]
        immutable=true
        "#,
    )
    .unwrap();
    let c = cfg.cache.node_config();
    let k = ObjectKey {
        bucket: "b".into(),
        key: "k".into(),
    };
    let other = ObjectKey {
        bucket: "b".into(),
        key: "other".into(),
    };
    let meta = Meta {
        etag: ETag("\"old\"".into()),
        size: 10,
        headers: vec![],
    };
    {
        let (d, _) = Disk::open(&dir, c.store).unwrap();
        d.append(&k, Some(&meta)).unwrap();
        d.append(&k, Some(&meta)).unwrap();
        d.sync_metadata().unwrap();
    }
    {
        let (d, recovery) = Disk::open(&dir, c.store).unwrap();
        let disk = Arc::new(d);
        disk.start_journal();
        let n = Node::recover(
            NodeId(0),
            cfg.ring(),
            c.clone(),
            recovery.records,
            recovery.metadata,
            recovery.purges,
        );
        let metrics: Arc<Metrics> = Arc::default();
        let origins = Rc::new(Origins::new(&cfg, client(), metrics.clone()));
        let peers = Peers::new(cfg.addresses(), "test".into(), None, TcpConfig::default());
        let local = tokio::task::LocalSet::new();
        let _enter = local.enter();
        let engine = NodeEngine::new(n, origins, peers, disk.clone(), cfg.addresses(), metrics);
        // Cross the rewrite threshold while only the journal can make progress.
        NodeEngine::written(&engine, &other, true);

        NodeEngine::purge(&engine, &k, true).await.unwrap();
        // Drop without a clean shutdown or running more local tasks.
    }
    let (_d, recovery) = Disk::open(&dir, c.store).unwrap();
    let n = Node::recover(
        NodeId(0),
        cfg.ring(),
        c.clone(),
        recovery.records,
        recovery.metadata,
        recovery.purges,
    );

    assert!(n.saved_metadata().is_empty());
}
