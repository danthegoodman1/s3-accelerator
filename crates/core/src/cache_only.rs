//! Disposable whole objects. The owner stages bytes outside the index, then
//! publishes after a successful write. Only the index chooses victims.

use crate::Time;
use crate::placement::{NodeId, Placement, Ring};
use crate::s3::{self, Answer, ETag, ObjectKey, Request, ResponseHead};
use std::collections::{BTreeMap, BTreeSet};

pub fn home(ring: &Ring, key: &ObjectKey) -> Option<NodeId> {
    ring.owner(Placement::Home(key).hash())
}

#[derive(Clone, Debug)]
pub struct Value {
    pub size: u64,
    pub etag: ETag,
    pub headers: Vec<(String, String)>,
    /// Absolute milliseconds, so downtime counts toward expiration.
    pub expires: Option<Time>,
}

impl Value {
    pub fn expired(&self, now: Time) -> bool {
        self.expires.is_some_and(|deadline| now >= deadline)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    TooLarge,
    Busy,
}

/// One turn on the thread that also serves S3 reads.
const BATCH: usize = 128;

/// Keep access to the index serialized until the pending value is installed.
/// Upload reservations are independent and can continue between turns.
#[must_use]
pub struct Publication {
    pub discarded: Vec<ObjectKey>,
    pub pending: Option<(ObjectKey, Value)>,
}

pub struct Cache {
    capacity: u64,
    limit: usize,
    staging: u64,
    uploads: usize,
    bytes: u64,
    order: u64,
    values: BTreeMap<ObjectKey, (Value, u64)>,
    lru: BTreeMap<u64, ObjectKey>,
    deadlines: BTreeSet<(Time, ObjectKey)>,
}

impl Cache {
    pub fn new(capacity: u64, limit: usize) -> Cache {
        assert!(capacity > 0 && limit > 0);
        Cache {
            capacity,
            limit,
            staging: 0,
            uploads: 0,
            bytes: 0,
            order: 0,
            values: BTreeMap::new(),
            lru: BTreeMap::new(),
            deadlines: BTreeSet::new(),
        }
    }

    /// Staging a replacement cannot evict the value it might replace.
    pub fn reserve(&mut self, size: u64) -> Result<(), Refused> {
        if size > self.capacity {
            return Err(Refused::TooLarge);
        }
        if self.uploads >= self.limit || size > self.capacity - self.staging {
            return Err(Refused::Busy);
        }
        self.uploads += 1;
        self.staging += size;
        Ok(())
    }

    pub fn release(&mut self, size: u64) {
        self.uploads -= 1;
        self.staging -= size;
    }

    pub fn idle(&self) -> bool {
        self.uploads == 0
    }

    pub fn delete(&mut self, key: &ObjectKey) {
        if let Some((value, order)) = self.values.remove(key) {
            self.bytes -= value.size;
            self.lru.remove(&order);
            if let Some(deadline) = value.expires {
                self.deadlines.remove(&(deadline, key.clone()));
            }
        }
    }

    /// After rename, make space for the new generation. Resume with the
    /// same timestamp and pending value after giving other work a turn.
    pub fn publish(&mut self, now: Time, key: ObjectKey, value: Value) -> Publication {
        assert!(value.size <= self.capacity);
        self.delete(&key);
        let mut discarded = Vec::new();
        if value.expired(now) {
            discarded.push(key);
            return Publication {
                discarded,
                pending: None,
            };
        }
        // Only collect expired values when space is needed. The periodic
        // sweep handles the rest. Expiration and LRU share a single budget.
        while self.values.len() >= self.limit || value.size > self.capacity - self.bytes {
            if discarded.len() == BATCH {
                return Publication {
                    discarded,
                    pending: Some((key, value)),
                };
            }
            let victim = self
                .expired_key(now)
                .unwrap_or_else(|| self.lru.first_key_value().unwrap().1)
                .clone();
            self.delete(&victim);
            discarded.push(victim);
        }
        self.bytes += value.size;
        self.order += 1;
        self.lru.insert(self.order, key.clone());
        if let Some(deadline) = value.expires {
            self.deadlines.insert((deadline, key.clone()));
        }
        self.values.insert(key, (value, self.order));
        Publication {
            discarded,
            pending: None,
        }
    }

    fn expired_key(&self, now: Time) -> Option<&ObjectKey> {
        let (deadline, key) = self.deadlines.first()?;
        (*deadline <= now).then_some(key)
    }

    pub fn expire(&mut self, now: Time) -> Vec<ObjectKey> {
        let mut discarded = Vec::new();
        while discarded.len() < BATCH
            && let Some(key) = self.expired_key(now)
        {
            let key = key.clone();
            self.delete(&key);
            discarded.push(key);
        }
        discarded
    }

    pub fn read(&mut self, now: Time, request: &Request) -> Answer {
        let Some((value, order)) = self
            .values
            .get_mut(&request.key)
            .filter(|(value, _)| !value.expired(now))
        else {
            return Answer::Head(ResponseHead::status(404));
        };
        self.lru.remove(order);
        self.order += 1;
        *order = self.order;
        self.lru.insert(*order, request.key.clone());
        s3::answer(request, &value.etag, value.size, &value.headers)
    }
}
