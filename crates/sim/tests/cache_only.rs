//! The application, rather than S3, owns the reference values. An ordered
//! vector models whole-value LRU independently of the core's indexes.

use s3_accelerator_core::Time;
use s3_accelerator_core::cache_only::{Cache, Refused, Value, home};
use s3_accelerator_core::placement::{Member, NodeId, Placement, Ring};
use s3_accelerator_core::s3::{Answer, ETag, ObjectKey, Request};
use s3_accelerator_sim::prng::Prng;

fn key(id: u64) -> ObjectKey {
    ObjectKey {
        bucket: "scratch".into(),
        key: id.to_string(),
    }
}

fn value(size: u64, version: u64, expires: Option<Time>) -> Value {
    Value {
        size,
        etag: ETag(format!("\"{version}\"")),
        expires,
        headers: vec![],
    }
}

#[test]
fn readers_see_the_last_publication_while_an_upload_is_staged_or_aborted() {
    let mut cache = Cache::new(20, 2);
    let request = Request::get(key(0));
    assert!(
        cache
            .publish(Time(0), key(0), value(20, 1, Some(Time(10))))
            .pending
            .is_none()
    );
    assert_eq!(cache.reserve(21), Err(Refused::TooLarge));
    cache.reserve(20).unwrap();
    assert_eq!(cache.reserve(1), Err(Refused::Busy));
    assert!(!cache.idle());
    for now in 1..=2 {
        let Answer::Body {
            head,
            first: 0,
            last: 19,
        } = cache.read(Time(now), &request)
        else {
            panic!()
        };
        assert_eq!(head.etag, Some(ETag("\"1\"".into())));
        if now == 1 {
            cache.release(20);
        }
    }
    assert!(cache.idle());
    assert!(
        cache
            .publish(Time(9), key(0), value(12, 2, Some(Time(11))))
            .pending
            .is_none()
    );
    assert!(cache.expire(Time(10)).is_empty());
    assert!(matches!(
        cache.read(Time(10), &request),
        Answer::Body { last: 11, .. }
    ));
    assert!(matches!(cache.read(Time(11), &request), Answer::Head(head) if head.status == 404));
    assert_eq!(cache.expire(Time(11)), vec![key(0)]);
}

#[test]
fn publication_shares_one_budget_between_expired_and_lru_victims() {
    let mut cache = Cache::new(400, 400);
    for i in 0..400 {
        let expires = (i >= 200).then_some(Time(10));
        let batch = cache.publish(Time(1), key(i), value(1, i, expires));
        assert!(batch.pending.is_none() && batch.discarded.is_empty());
    }
    // The oldest key is being replaced. The newest 200 have expired.
    // The last 72 expired entries and first 56 LRU victims share a turn.
    let mut pending = Some((key(0), value(399, 500, None)));
    let mut discarded = Vec::new();
    for expected in [128, 128, 128, 14] {
        let (key, value) = pending.unwrap();
        let batch = cache.publish(Time(10), key, value);
        assert_eq!(batch.discarded.len(), expected);
        discarded.extend(batch.discarded);
        pending = batch.pending;
    }
    assert!(pending.is_none());
    let mut expired: Vec<_> = (200..400).map(key).collect();
    expired.sort();
    assert_eq!(&discarded[..200], expired);
    assert_eq!(&discarded[200..], (1..199).map(key).collect::<Vec<_>>());
    for (id, size) in [(0, 399), (199, 1)] {
        let Answer::Body { head, .. } = cache.read(Time(10), &Request::get(key(id))) else {
            panic!("missing live value {id}");
        };
        assert_eq!(head.content_length, size);
    }
}

#[test]
fn a_deadline_wave_does_not_make_an_unrelated_put_drain_the_backlog() {
    let mut cache = Cache::new(1000, 1000);
    for i in 0..300 {
        let batch = cache.publish(Time(1), key(i), value(1, i, Some(Time(10))));
        assert!(batch.pending.is_none() && batch.discarded.is_empty());
    }
    let batch = cache.publish(Time(10), key(301), value(1, 301, None));
    assert!(batch.pending.is_none() && batch.discarded.is_empty());
    assert!(
        matches!(cache.read(Time(10), &Request::get(key(2))), Answer::Head(h) if h.status == 404)
    );
    for expected in [128, 128, 44, 0] {
        assert_eq!(cache.expire(Time(10)).len(), expected);
    }
}

#[test]
fn cache_only_operations_follow_a_whole_object_model() {
    let ring = Ring::new(
        1,
        (0..3)
            .map(|i| Member {
                id: NodeId(i),
                weight: 1.try_into().unwrap(),
            })
            .collect(),
    );
    for seed in 0..64 {
        let mut input = Prng::stream(seed, "cache-only operations");
        let mut sizes = Prng::stream(seed, "cache-only sizes");
        let mut expiry = Prng::stream(seed, "cache-only expiry");
        let mut caches = [(); 3].map(|_| Cache::new(32, 4));
        let mut model = [(); 3].map(|_| Vec::<(ObjectKey, u64, u64, u64)>::new());
        for t in 0..1000 {
            let key = key(input.below(18));
            let owner = ring.owner(Placement::Home(&key).hash()).unwrap();
            let entries = &mut model[owner.0 as usize];
            let cache = &mut caches[home(&ring, &key).unwrap().0 as usize];
            entries.retain(|e| e.3 > t);
            let previous = entries
                .iter()
                .position(|e| e.0 == key)
                .map(|i| entries.remove(i));
            match input.below(10) {
                0 => cache.delete(&key),
                1..=4 => {
                    let size = sizes.below(33);
                    let expires = if expiry.percent(40) {
                        t + expiry.range(1..=20)
                    } else {
                        u64::MAX
                    };
                    while entries.len() >= 4 || entries.iter().map(|e| e.1).sum::<u64>() + size > 32
                    {
                        entries.remove(0);
                    }
                    entries.push((key.clone(), size, t, expires));
                    let batch = cache.publish(Time(t), key, value(size, t, Some(Time(expires))));
                    assert!(batch.pending.is_none());
                }
                _ => {
                    let head = match cache.read(Time(t), &Request::get(key)) {
                        Answer::Head(head) | Answer::Body { head, .. } => head,
                    };
                    if let Some(entry) = previous {
                        assert_eq!(head.status, 200, "seed {seed}, step {t}");
                        assert_eq!(head.content_length, entry.1);
                        assert_eq!(head.etag, Some(ETag(format!("\"{}\"", entry.2))));
                        entries.push(entry);
                    } else {
                        assert_eq!(head.status, 404, "seed {seed}, step {t}");
                    }
                }
            }
        }
    }
}
