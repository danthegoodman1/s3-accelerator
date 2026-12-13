//! Isolate core work that can delay a socket, with synthetic heads and
//! records. Run in release mode. Each row is the median of five fresh nodes
//! or gateways. No clocks, payloads or disk operations enter the core.
use s3_accelerator::config::CacheConfig;
use s3_accelerator_core::{
    Time,
    gateway::{self, ClientRequestId, Gateway},
    node::{self, GatewayRequestId, Node, Read, Recovered, SlotRecord},
    placement::{Member, NodeId, Placement, PlacementHash, Ring},
    s3::{ETag, ObjectKey, Request, ResponseHead},
    store::{Location, VersionId},
};
use std::{
    hint::black_box,
    num::NonZeroU32,
    time::{Duration, Instant},
};

const MIB: u64 = 1 << 20;

fn ring(count: u64) -> Ring {
    Ring::new(
        count,
        (0..count)
            .map(|id| Member {
                id: NodeId(id),
                weight: NonZeroU32::MIN,
            })
            .collect(),
    )
}

fn key() -> ObjectKey {
    ObjectKey {
        bucket: "b".into(),
        key: "k".into(),
    }
}

fn head(size: u64) -> ResponseHead {
    ResponseHead {
        etag: Some(ETag("\"v1\"".into())),
        content_length: size,
        ..ResponseHead::status(200)
    }
}

fn cold(size: u64) -> Duration {
    let ring = ring(192);
    let home = ring.owner(Placement::Home(&key()).hash()).unwrap();
    let mut node = Node::new(home, ring, CacheConfig::default().node_config());
    let read = Read::Object {
        request: Request::get(key()),
        direct: false,
        first_part: 0,
        stale: None,
    };
    node.on_request(Time(0), GatewayRequestId(0), read);
    let origin = node
        .drain()
        .into_iter()
        .find_map(|action| match action {
            node::Action::Fetch { origin, .. } => Some(origin),
            _ => None,
        })
        .unwrap();
    let head = head(size);
    let start = Instant::now();
    node.on_origin_response(Time(1), origin, head);
    black_box(&node);
    start.elapsed()
}

fn resume(size: u64) -> Duration {
    let mut gateway = Gateway::new(ring(3), CacheConfig::default().gateway_config());
    gateway.on_request(Time(0), ClientRequestId(0), Request::get(key()));
    let home = gateway
        .drain()
        .into_iter()
        .find_map(|action| match action {
            gateway::Action::Send { id, .. } => Some(id),
            _ => None,
        })
        .unwrap();
    gateway.on_node_response(Time(1), home, head(size), None, false);
    gateway.drain();
    let start = Instant::now();
    gateway.on_forwarded(Time(2), home, MIB);
    let elapsed = start.elapsed();
    let bytes: u64 = gateway
        .drain()
        .into_iter()
        .map(|action| match action {
            gateway::Action::Send {
                read: Read::Range(r),
                ..
            } => r.last - r.first + 1,
            _ => 0,
        })
        .sum();
    assert!(bytes > 0);
    black_box(bytes);
    elapsed
}

fn changes(count: u32) -> Duration {
    let keys: Vec<_> = (0..count)
        .map(|i| ObjectKey {
            key: i.to_string(),
            ..key()
        })
        .collect();
    let mut node = Node::new(NodeId(0), ring(1), CacheConfig::default().node_config());
    let start = Instant::now();
    for key in &keys {
        node.on_write(Time(1), key);
    }
    black_box(&node);
    start.elapsed()
}

fn replay(extents: u32, sparse: bool) -> (Node, Duration) {
    let config = CacheConfig {
        extents,
        ..Default::default()
    }
    .node_config();
    let records: Vec<_> = (0..extents)
        .step_by(if sparse { 8 } else { 1 })
        .map(|extent| {
            let index = u64::from(extent);
            let len = if sparse {
                4096 << ((index / 8) % 9)
            } else {
                MIB
            };
            let record = SlotRecord {
                version: VersionId { key: 0, version: 1 },
                index,
                len,
                placement: PlacementHash(index / 16),
            };
            Recovered {
                location: Location { extent, offset: 0 },
                record,
                checksum: 0,
                trusted: true,
            }
        })
        .collect();
    let original = ring(1);
    let start = Instant::now();
    let node = Node::recover(NodeId(0), original, config, records, [], []);
    (node, start.elapsed())
}

fn expiry(extents: u32) -> Duration {
    let (mut node, _) = replay(extents, false);
    node.on_ring(Time(1), ring(192));
    // Jump to expiry without any earlier ticks, the worst case for a
    // resize. Measure just the time readers have to wait on this tick.
    let start = Instant::now();
    node.on_tick(Time(600_001));
    black_box(&node);
    start.elapsed()
}

fn measure(name: &str, size: u32, run: impl Fn() -> Duration) {
    let mut timings = std::array::from_fn::<_, 5, _>(|_| run());
    timings.sort();
    println!("{name},{size},{}", timings[2].as_nanos());
}

fn main() {
    println!("operation,size,median_ns");
    for gib in [1, 64, 1024] {
        let size = u64::from(gib) << 30;
        measure("first_get_gib", gib, || cold(size));
        measure("resume_gib", gib, || resume(size));
    }
    for count in [4000, 8000, 16000] {
        measure("changed_keys", count, || changes(count));
    }
    for count in [16384, 32768, 65536] {
        measure("dense_extents", count, || replay(count, false).1);
        measure("sparse_extents", count, || replay(count, true).1);
        measure("expiry_blocks", count, || expiry(count));
    }
}
