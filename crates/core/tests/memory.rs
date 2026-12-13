//! What the store's index costs in memory per block, which the spec's
//! Index bullet states. A counting allocator measures the heap the store
//! holds once full and evicting, with its ghost queue in use.

use s3_accelerator_core::placement::PlacementHash;
use s3_accelerator_core::store::{BlockKey, Store, StoreConfig, VersionId};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to the system allocator unchanged; the counter
// only tallies the sizes it hands out and takes back.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        HELD.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        HELD.fetch_add(new_size, Ordering::Relaxed);
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Heap bytes per block of a store with `extents` extents of `extent_size`
/// bytes, full of `block`-byte blocks after admitting twice its capacity.
fn bytes_per_block(extent_size: u64, extents: u32, block: u64) -> f64 {
    let before = HELD.load(Ordering::Relaxed);
    let mut store = Store::new(StoreConfig {
        extent_size,
        extents,
        min_slot: 4 << 10,
        max_slot: 1 << 20,
    });
    let capacity = extent_size / block * u64::from(extents);
    for index in 0..2 * capacity {
        let key = BlockKey {
            version: VersionId {
                key: index,
                version: u128::from(index),
            },
            index: 0,
        };
        store
            .reserve(key, block, index, PlacementHash(index))
            .expect("a slot");
        store.filled(key);
        store.drain_evicted();
    }
    let held = HELD.load(Ordering::Relaxed) - before;
    assert_eq!(store.blocks().count() as u64, capacity);
    drop(store);
    held as f64 / capacity as f64
}

/// Retained heap and allocation calls through first dispatch or resume,
/// including the actions the driver has yet to take.
fn plan(nodes: u64, size: u64, resume: bool) -> (usize, usize) {
    use s3_accelerator_core::{
        Time,
        gateway::{Action, ClientRequestId, Config, Gateway},
        layout::Layout,
        node::{BucketPolicy, Freshness, ObjectMeta},
        placement::{Member, NodeId, Ring},
        s3::{ETag, ObjectKey, Request, ResponseHead},
    };
    let ring = Ring::new(
        1,
        (0..nodes)
            .map(|i| Member {
                id: NodeId(i),
                weight: std::num::NonZeroU32::MIN,
            })
            .collect(),
    );
    let mut gateway = Gateway::new(
        ring,
        Config {
            layout: Layout::new(1 << 20, 16),
            metadata_capacity: 16,
            metadata_ttl: 1000,
            purge_window: 10_000,
            read_ahead: 64 << 20,
            node_timeout: 1000,
            suspect_ttl: 100,
            default_policy: BucketPolicy {
                freshness: Freshness::Immutable,
                admit_on_first_read: false,
                warm_on_write: false,
            },
            buckets: Default::default(),
        },
    );
    let held = HELD.load(Ordering::Relaxed);
    let calls = ALLOCATIONS.load(Ordering::Relaxed);
    let key = ObjectKey {
        bucket: "b".into(),
        key: "k".into(),
    };
    gateway.on_request(Time(0), ClientRequestId(0), Request::get(key));
    let Some(Action::Send { id, .. }) = gateway.drain().pop() else {
        panic!("home request")
    };
    let etag = ETag("\"v1\"".into());
    if resume {
        let head = ResponseHead {
            content_length: size,
            etag: Some(etag),
            ..ResponseHead::status(200)
        };
        gateway.on_node_response(Time(1), id, head, None, false);
        gateway.drain();
        gateway.on_forwarded(Time(2), id, 1 << 20);
    } else {
        gateway.on_node_metadata(
            Time(1),
            id,
            ObjectMeta {
                size,
                etag,
                headers: vec![],
                age: 0,
            },
        );
    }
    (
        HELD.load(Ordering::Relaxed) - held,
        ALLOCATIONS.load(Ordering::Relaxed) - calls,
    )
}

// The allocator is process-wide. Keep its measurements in one test.
#[test]
fn planning_is_bounded_and_the_index_costs_what_the_spec_says() {
    for (nodes, resume) in [(1, false), (3, false), (3, true)] {
        let small = plan(nodes, 1 << 30, resume);
        let large = plan(nodes, 1 << 40, resume);
        println!("{nodes} nodes, resume={resume}, (heap bytes, allocations) = {large:?}");
        assert_eq!(small, large);
        assert!(large.0 < 64 * 1024 && large.1 < 256);
    }
    // 1 MiB blocks in one-block extents: the default.
    let large = bytes_per_block(1 << 20, 100_000, 1 << 20);
    // 4 KiB blocks, 256 to an extent.
    let small = bytes_per_block(1 << 20, 400, 4 << 10);
    println!("bytes per block: {large:.0} for 1 MiB blocks, {small:.0} for 4 KiB blocks");
    assert!(large < 420.0, "{large:.0} bytes per 1 MiB block");
    assert!(small < 340.0, "{small:.0} bytes per 4 KiB block");
}
