//! Purges: the home drops an object's metadata and blocks, and has every
//! other node drop theirs, telling each again until it confirms.

use s3_accelerator_core::s3::{ObjectKey, Request};
use s3_accelerator_sim::{IMMUTABLE_BUCKET, Options, Simulator, TTL_BUCKET};

/// Three nodes, 64-byte blocks in 4-block chunks, blocks stored on their
/// first read: a 1,500-byte object's middle chunks spread across nodes.
fn options() -> Options {
    let mut options = Options::scenario();
    options.nodes = 3;
    options.ttl_admit_on_first_read = true;
    options
}

fn key() -> ObjectKey {
    ObjectKey {
        bucket: TTL_BUCKET.into(),
        key: "k".into(),
    }
}

/// A node other than the home that holds blocks of the object, which two
/// reads spread, the second from the chunks' owners, and then deleted from
/// S3.
fn cached_and_deleted(sim: &mut Simulator) -> usize {
    let key = key();
    sim.put(&key, 1_500);
    for _ in 0..2 {
        sim.read(Request::get(key.clone())).unwrap();
    }
    sim.delete(&key);
    let home = sim.home(&key);
    (0..3)
        .find(|&node| node != home && sim.recorded_blocks_of(node, &key) > 0)
        .expect("a chunk owner holds blocks")
}

fn assert_purged(sim: &Simulator) {
    let key = key();
    for node in 0..3 {
        assert_eq!(sim.recorded_blocks_of(node, &key), 0, "node {node}");
        assert_eq!(sim.pending_purges(node), [], "node {node}");
    }
}

/// Lets a coordinator tell nodes again, a few times over.
fn wait(sim: &mut Simulator) {
    for _ in 0..1_000 {
        sim.step().unwrap();
    }
}

#[test]
fn a_purge_drops_every_block_of_the_object() {
    let mut sim = Simulator::new(1, options());
    cached_and_deleted(&mut sim);
    sim.purge(&key()).unwrap();
    assert_purged(&sim);
    let (head, _) = sim.read(Request::get(key())).unwrap();
    assert_eq!(head.status, 404);
}

/// A chunk owner down during the purge keeps its blocks until it is back;
/// the home tells it again until it confirms.
#[test]
fn an_owner_down_during_a_purge_drops_its_blocks_once_back() {
    let mut sim = Simulator::new(1, options());
    let owner = cached_and_deleted(&mut sim);
    sim.shut_down(owner).unwrap();
    sim.purge(&key()).unwrap();
    let home = sim.home(&key());
    assert_eq!(sim.pending_purges(home), [(key(), vec![owner])]);
    sim.restart(owner).unwrap();
    wait(&mut sim);
    assert_purged(&sim);
}

/// The home records which nodes a purge waits on durably, so a home that
/// crashed and restarted still tells an owner that was down.
#[test]
fn a_home_restarted_during_a_purge_still_tells_the_owners() {
    let mut sim = Simulator::new(1, options());
    let owner = cached_and_deleted(&mut sim);
    sim.shut_down(owner).unwrap();
    sim.purge(&key()).unwrap();
    let home = sim.home(&key());
    sim.crash(home).unwrap();
    sim.restart(home).unwrap();
    sim.restart(owner).unwrap();
    wait(&mut sim);
    assert_purged(&sim);
}

/// A purge that arrives while a response is still sending its blocks drops
/// their records at once, so a crash before the send ends brings nothing
/// back; the blocks go once the send is done.
#[test]
fn a_purge_during_a_read_leaves_nothing_a_crash_restores() {
    let mut options = options();
    options.send_delay_max = 100;
    let mut sim = Simulator::new(1, options);
    let key = key();
    sim.put(&key, 1_500);
    for _ in 0..2 {
        sim.read(Request::get(key.clone())).unwrap();
    }
    let home = sim.home(&key);
    sim.start(Request::get(key.clone()));
    for _ in 0..50 {
        if sim.sends_in_progress(home) > 0 {
            break;
        }
        sim.step().unwrap();
    }
    assert!(sim.sends_in_progress(home) > 0);
    sim.start_purge(&key).unwrap();
    assert_eq!(sim.recorded_blocks_of(home, &key), 0);
    sim.crash(home).unwrap();
    sim.restart(home).unwrap();
    assert_eq!(sim.recorded_blocks_of(home, &key), 0);
}

/// A gateway keeps an immutable object's metadata for the purge window at
/// most, so a purge reaches every gateway within it: a gateway that cached
/// the object answers a HEAD from its cache until then, and after it asks
/// the home, which purged the metadata and fetches it again.
#[test]
fn a_purge_reaches_every_gateway_within_the_purge_window() {
    let mut options = options();
    options.gateways = 2;
    let mut sim = Simulator::new(1, options);
    let key = ObjectKey {
        bucket: IMMUTABLE_BUCKET.into(),
        key: "k".into(),
    };
    sim.put(&key, 100);
    let head = |sim: &mut Simulator| {
        let before = sim.summary().origin_requests;
        let (head, _) = sim.read_through(1, Request::head(key.clone())).unwrap();
        assert_eq!(head.status, 200);
        sim.summary().origin_requests - before
    };
    assert_eq!(head(&mut sim), 1);
    sim.purge(&key).unwrap();
    assert_eq!(head(&mut sim), 0, "within the purge window");
    for _ in 0..5_000 {
        sim.step().unwrap();
    }
    assert_eq!(head(&mut sim), 1, "after the purge window");
}

#[test]
fn overlapping_purges_survive_a_coordinator_crash() {
    let mut sim = Simulator::new(3, options());
    let owner = cached_and_deleted(&mut sim);
    let home = sim.home(&key());
    sim.start_purge(&key()).unwrap();
    sim.shut_down(owner).unwrap();
    sim.start_purge(&key()).unwrap();
    sim.crash(home).unwrap();
    sim.restart(home).unwrap();
    wait(&mut sim);
    assert_eq!(sim.pending_purges(home), [(key(), vec![owner])]);
    sim.restart(owner).unwrap();
    wait(&mut sim);
    assert_purged(&sim);
}

// Cancelling a warm check must also release the driver's pending request.
#[test]
fn a_purge_releases_the_superseded_warm_check() {
    Simulator::from_seed(3).run().unwrap();
}
