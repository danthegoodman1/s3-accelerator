//! The gateway: plans each client read and sends its parts to the storage
//! nodes that own them.
//!
//! A gateway that knows an object's metadata answers preconditions and
//! `HeadObject` itself, and reads each byte range from the node that owns
//! it, fanning out across nodes. Otherwise it asks the object's home, whose
//! answer carries the metadata. Every range read names the version, so the
//! parts of one response belong to one version; a node that finds the
//! object changed sends the read back, and the gateway forgets the metadata
//! and plans again.
//!
//! The response starts once the first part answers, and the parts' bodies
//! follow in order. If a body ends early, the gateway asks the next
//! candidates for the rest of that version; if the object changed, or no
//! node can serve the rest, the response ends early and the client retries.

use crate::layout::Layout;
use crate::node::{BucketPolicy, Freshness, HotHint, ObjectMeta, RangeRead, Read};
use crate::placement::{NodeId, Placement, PlacementHash, Ring, down_version};
use crate::s3::{Answer, ContentRange, ETag, Method, ObjectKey, Request, ResponseHead, answer};
use crate::{Time, Validated};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Stale retries after which a read goes to S3 directly, through the home,
/// uncached: a read whose object keeps changing still finishes.
const STALE_RETRIES: u32 = 4;

/// A client request, numbered by the gateway's owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ClientRequestId(pub u64);

/// A request the gateway sent to a storage node, numbered by the gateway.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeRequestId(pub u64);

#[derive(Clone, Debug)]
pub struct Config {
    pub layout: Layout,
    pub default_policy: BucketPolicy,
    pub buckets: BTreeMap<String, BucketPolicy>,
    /// Objects whose metadata the gateway keeps.
    pub metadata_capacity: usize,
    /// How long the gateway keeps metadata of objects that may change, in
    /// milliseconds, however long the bucket's policy would allow.
    pub metadata_ttl: u64,
    /// How long the gateway keeps metadata of immutable objects, in
    /// milliseconds, so a purge reaches it within that time.
    pub purge_window: u64,
    /// Outstanding range bytes per response, including the part in transit.
    pub read_ahead: u64,
    /// Milliseconds a node has to answer before the gateway asks the next
    /// rendezvous candidate.
    pub node_timeout: u64,
    /// Milliseconds the gateway routes around a node that timed out.
    pub suspect_ttl: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Send `read` to `node`.
    Send {
        node: NodeId,
        id: NodeRequestId,
        read: Read,
        /// The client's read the request serves.
        request: ClientRequestId,
    },
    /// Start the client's response with `head`. `Forward` actions supply
    /// its body, which ends after `head.content_length` bytes or at `Abort`.
    Start {
        request: ClientRequestId,
        head: ResponseHead,
    },
    /// Copy the first `len` bytes of the body of the node's response to
    /// `from` into the client's response, then call `on_forwarded` with the
    /// bytes copied. The body is not needed after.
    Forward {
        request: ClientRequestId,
        from: NodeRequestId,
        len: u64,
    },
    /// End the client's started response before its body is complete: the
    /// object changed, or no node could serve the rest. No `Forward` for it
    /// is in progress.
    Abort { request: ClientRequestId },
    /// Answer the client with `head` and no body.
    Respond {
        request: ClientRequestId,
        head: ResponseHead,
    },
    /// Drop the body of the node's response to `id`, which the client's
    /// response will not use.
    Discard { id: NodeRequestId },
    /// Abort an unanswered exchange. A racing late answer is still safe.
    Cancel { id: NodeRequestId },
    /// Fetch the ring from `node`, and pass it to `on_ring`.
    FetchRing { node: NodeId },
    /// Every node the ring names for a read failed: fetch the ring from a
    /// node the owner knows of otherwise, and pass it to `on_ring`.
    FindRing,
}

pub struct Gateway {
    config: Config,
    ring: Ring,
    cache: MetadataCache,
    now: Time,
    next_node_request: u64,
    reads: BTreeMap<ClientRequestId, ClientRead>,
    /// The node requests of reads in progress.
    parts: BTreeMap<NodeRequestId, Part>,
    /// Nodes that timed out or refused a connection, and until when the
    /// gateway routes around them.
    suspects: BTreeMap<NodeId, Time>,
    /// Nodes the last ring's membership held down, which the gateway routes
    /// around, and their version.
    down: BTreeSet<NodeId>,
    down_version: u64,
    /// When the gateway last fetched a ring only for its down nodes.
    down_fetched: Option<Time>,
    /// Keys written through a node other than their home, and until when
    /// the gateway reads them directly from S3: the home may keep metadata
    /// from before the write until the bucket's TTL runs out.
    detours: BTreeMap<ObjectKey, Time>,
    /// Hot placements: the nodes the gateway spreads their reads across,
    /// until when, and which it asks next.
    hot: BTreeMap<PlacementHash, (Vec<NodeId>, Time, usize)>,
    /// When the gateway last asked a node for its ring, until it arrives.
    fetching_ring: Option<Time>,
    /// Limit requests to a peer that still advertises a stale route.
    route_fetches: BTreeMap<NodeId, (u64, Time)>,
    /// Whether a node has answered the gateway. Until one does, the
    /// gateway asks the nodes it knows for a ring once a suspect window,
    /// last at `unheard_asked`.
    heard: bool,
    unheard_asked: Option<Time>,
    actions: Vec<Action>,
}

struct ClientRead {
    request: Request,
    arrived: Time,
    stage: Stage,
    /// Times a node found the object changed during this read.
    retries: u32,
    /// Runs of the body not yet asked for, of the version the read serves,
    /// asked for as the parts before them are forwarded.
    ahead: Option<Ahead>,
}

struct Ahead {
    key: ObjectKey,
    etag: ETag,
    size: u64,
    next: u64,
    last: u64,
    /// A resumed home response avoids failed nodes across windows.
    tried: Vec<NodeId>,
}

enum Stage {
    /// Planning has not started or is starting again.
    Planning,
    /// The home was asked, at `sent`.
    Home { sent: Time, order: u64 },
    /// Parts were sent to their owners. The first answer in byte order
    /// starts the response.
    Parts {
        head: ResponseHead,
        parts: VecDeque<NodeRequestId>,
    },
    /// The response started, and `parts` hold the rest of its body in
    /// order. The first is forwarded once it has answered.
    Streaming {
        parts: VecDeque<NodeRequestId>,
        /// Body bytes not yet forwarded.
        remaining: u64,
        forwarding: bool,
        /// The response ends early once the forward in progress finishes.
        aborted: bool,
    },
}

/// A node request of a read in progress.
struct Part {
    read: ClientRequestId,
    what: What,
    node: NodeId,
    sent: Time,
    /// Nodes asked before this one, which timed out or failed.
    tried: Vec<NodeId>,
    /// The node's answer, once it arrives.
    answer: Option<ResponseHead>,
}

/// Bytes `first..=last` of a version that share a placement.
type Run = (PlacementHash, u64, u64);

/// What a part asks a node for.
#[derive(Clone)]
enum What {
    /// A client's request, from the object's home.
    Object(Read, PlacementHash),
    /// Bytes of one version: runs that went to one node, each with its own
    /// placement, so a failover can send each to its own next candidate.
    Range {
        key: ObjectKey,
        etag: ETag,
        size: u64,
        runs: Vec<Run>,
    },
}

impl What {
    /// Validate a partial response. A single-member home may return
    /// the first range with metadata for a whole-object GET. In that
    /// case the client gets the full head and a cursor for the rest.
    fn accept_range(
        &mut self,
        layout: Layout,
        head: &ResponseHead,
        meta: Option<&ObjectMeta>,
    ) -> Result<Option<(ResponseHead, Ahead)>, ()> {
        let Self::Object(
            Read::Object {
                request,
                first_part,
                ..
            },
            _,
        ) = self
        else {
            return self.answered_by(head).then_some(None).ok_or(());
        };
        if request.range.is_some() {
            return Ok(None);
        }
        let len = *first_part;
        let meta = meta.ok_or(())?;
        if len == 0 || len >= meta.size || head.content_length != len {
            return Err(());
        }
        let Answer::Body {
            head: client,
            first: 0,
            last,
        } = answer(request, &meta.etag, meta.size, &meta.headers)
        else {
            return Err(());
        };
        // Treat this as an ordinary range even on a short send. The
        // whole-response retry path would replace the remaining cursor.
        let range = Self::Range {
            key: request.key.clone(),
            etag: meta.etag.clone(),
            size: meta.size,
            runs: layout
                .runs(&request.key, meta.size, 0, len - 1)
                .map(|(placement, first, last)| (placement.hash(), first, last))
                .collect(),
        };
        if !range.answered_by(head) {
            return Err(());
        }
        let ahead = Ahead {
            key: request.key.clone(),
            etag: meta.etag.clone(),
            size: meta.size,
            next: len,
            last,
            tried: Vec::new(),
        };
        *self = range;
        Ok(Some((client, ahead)))
    }

    /// Whether a 206 carries exactly the bytes this part asked for.
    fn answered_by(&self, head: &ResponseHead) -> bool {
        match self {
            What::Object(..) => true,
            What::Range {
                etag, size, runs, ..
            } => {
                let (first, last) = (runs[0].1, runs[runs.len() - 1].2);
                let range = ContentRange {
                    first,
                    last,
                    size: *size,
                };
                head.etag.as_ref() == Some(etag)
                    && head.content_range == Some(range)
                    && head.content_length == last - first + 1
            }
        }
    }

    fn read(&self) -> Read {
        match self {
            What::Object(read, _) => read.clone(),
            What::Range {
                key,
                etag,
                size,
                runs,
            } => Read::Range(RangeRead {
                key: key.clone(),
                etag: etag.clone(),
                size: *size,
                first: runs.first().expect("a part has runs").1,
                last: runs.last().expect("a part has runs").2,
            }),
        }
    }
}

impl Gateway {
    pub fn new(ring: Ring, config: Config) -> Gateway {
        assert!(config.metadata_capacity > 0, "no room for metadata");
        Gateway {
            cache: MetadataCache::new(config.metadata_capacity),
            config,
            ring,
            now: Time::default(),
            next_node_request: 0,
            reads: BTreeMap::new(),
            parts: BTreeMap::new(),
            detours: BTreeMap::new(),
            hot: BTreeMap::new(),
            suspects: BTreeMap::new(),
            down: BTreeSet::new(),
            down_version: 0,
            down_fetched: None,
            fetching_ring: None,
            route_fetches: BTreeMap::new(),
            heard: false,
            unheard_asked: None,
            actions: Vec::new(),
        }
    }

    /// Whether a node has answered the gateway, with a ring or with its
    /// ring's version.
    pub fn has_heard(&self) -> bool {
        self.heard
    }

    /// The ring the gateway routes by.
    pub fn ring(&self) -> &Ring {
        &self.ring
    }

    /// The nodes the last ring's membership held down.
    pub fn down(&self) -> &BTreeSet<NodeId> {
        &self.down
    }

    /// A node said these placements are hot: until each hint runs out, the
    /// gateway spreads their range reads across the nodes it names.
    pub fn on_hot(&mut self, now: Time, hints: Vec<HotHint>) {
        self.now = self.now.max(now);
        for hint in hints {
            if hint.until <= now || hint.nodes.is_empty() {
                continue;
            }
            let next = self
                .hot
                .get(&hint.placement)
                .map_or(0, |(_, _, next)| *next);
            self.hot
                .insert(hint.placement, (hint.nodes, hint.until, next));
        }
    }

    /// The nodes to pass a request for `target` through to S3, best first:
    /// the object's home, then its other rendezvous candidates, with nodes
    /// the gateway routes around last. A bucket's request names the bucket
    /// and an empty key.
    pub fn pass_candidates(&self, target: &ObjectKey) -> Vec<NodeId> {
        let mut candidates = self.ring.candidates(Placement::Home(target).hash());
        candidates.sort_by_key(|&node| self.avoided(node));
        candidates
    }

    /// Whether the gateway routes around `node`: it timed out or refused a
    /// connection lately, or its ring's membership holds it down.
    fn avoided(&self, node: NodeId) -> bool {
        self.suspects.contains_key(&node) || self.down.contains(&node)
    }

    /// A node answered with its ring's version and the version of the
    /// nodes its membership holds down. Either one other than the gateway's
    /// means the ring or its down nodes changed, so the gateway fetches the
    /// ring from that node, one fetch at a time.
    pub fn on_ring_version(&mut self, now: Time, from: NodeId, version: u64, down: u64) {
        self.now = self.now.max(now);
        self.heard = true;
        // A node that answers is up, whatever a ring said.
        self.down.remove(&from);
        let fetching = self
            .fetching_ring
            .is_some_and(|since| now.0 < since.0 + self.config.node_timeout);
        // Nodes' views of who is down differ while membership settles, so
        // a change in them alone fetches the ring once a suspect window.
        let down_only = version == self.ring.version();
        let lately = self
            .down_fetched
            .is_some_and(|at| now.0 < at.0 + self.config.suspect_ttl);
        if (down_only && (down == self.down_version || lately)) || fetching {
            return;
        }
        if down_only {
            self.down_fetched = Some(now);
        }
        self.fetching_ring = Some(now);
        self.actions.push(Action::FetchRing { node: from });
    }

    /// A node reports a different route table without moving placements.
    /// Some peers may be catching up. Keep ring discovery single-flight.
    pub fn on_routes_changed(&mut self, now: Time, node: NodeId, revision: u64) {
        if self
            .route_fetches
            .get(&node)
            .is_some_and(|&(stamp, until)| stamp == revision && now < until)
        {
            return;
        }
        if self.fetching_ring.is_none() {
            self.route_fetches
                .insert(node, (revision, Time(now.0 + self.config.suspect_ttl)));
            self.fetching_ring = Some(now);
            self.actions.push(Action::FetchRing { node });
        }
    }

    /// A ring fetch failed: the next answer with another version, or the
    /// next read no node can serve, asks again.
    pub fn on_ring_failed(&mut self, now: Time) {
        self.now = self.now.max(now);
        self.fetching_ring = None;
    }

    /// A node sent its ring and the nodes its membership holds down. Reads
    /// in progress keep the nodes they went to, unless a node they wait on
    /// is newly down: then they go to the next candidate. Later reads go by
    /// this ring, around the down nodes.
    pub fn on_ring(&mut self, now: Time, ring: Ring, down: Vec<NodeId>) {
        self.now = self.now.max(now);
        self.heard = true;
        self.fetching_ring = None;
        self.ring = ring;
        self.down_version = down_version(&down);
        let newly: BTreeSet<NodeId> = down
            .iter()
            .filter(|node| !self.down.contains(node))
            .copied()
            .collect();
        self.down = down.into_iter().collect();
        let waiting: Vec<NodeRequestId> = self
            .parts
            .iter()
            .filter(|(_, part)| part.answer.is_none() && newly.contains(&part.node))
            .map(|(&id, _)| id)
            .collect();
        for id in waiting {
            self.fail_over(now, id, None, false);
        }
    }

    /// A node request's connection failed before any answer: the node is
    /// routed around for a while, and the request goes to the next
    /// candidate.
    pub fn on_node_unreachable(&mut self, now: Time, id: NodeRequestId) {
        self.now = self.now.max(now);
        if self
            .parts
            .get(&id)
            .is_some_and(|part| part.answer.is_none())
        {
            self.fail_over(now, id, Some(ResponseHead::status(503)), true);
        }
    }

    /// True when no read is in progress.
    pub fn is_idle(&self) -> bool {
        self.reads.is_empty() && self.parts.is_empty()
    }

    /// The actions since the last drain, in the order the gateway took them.
    pub fn drain(&mut self) -> Vec<Action> {
        std::mem::take(&mut self.actions)
    }

    pub fn on_request(&mut self, now: Time, id: ClientRequestId, mut request: Request) {
        self.now = self.now.max(now);
        request.range = request.range.filter(|range| range.is_valid());
        let read = ClientRead {
            request,
            arrived: now,
            stage: Stage::Planning,
            retries: 0,
            ahead: None,
        };
        self.reads.insert(id, read);
        self.plan(now, id);
    }

    /// The destination has gone away. A forward already handed to the
    /// caller owns its body. Never report it as progress or replace it.
    pub fn on_cancel(&mut self, id: ClientRequestId) {
        let Some(read) = self.reads.remove(&id) else {
            return;
        };
        match read.stage {
            Stage::Planning => {}
            Stage::Home { .. } => {
                if let Some((&part, _)) = self.parts.iter().find(|(_, part)| part.read == id) {
                    self.abandon_parts([part]);
                }
            }
            Stage::Parts { parts, .. } => self.abandon_parts(parts),
            Stage::Streaming {
                mut parts,
                forwarding,
                ..
            } => {
                if forwarding && let Some(current) = parts.pop_front() {
                    self.parts.remove(&current);
                }
                self.abandon_parts(parts);
            }
        }
    }

    /// A write this gateway passed to S3 succeeded at `now`: it forgets
    /// the key's metadata, and ignores answers to reads sent before. `via`
    /// is the node that took the write or heard of it from the gateway.
    /// Unless that is the key's home, the gateway reads the key directly
    /// from S3 until the bucket's TTL has passed, by when the home's
    /// metadata from before the write has expired.
    pub fn on_write(&mut self, now: Time, key: &ObjectKey, via: Option<NodeId>) {
        self.now = self.now.max(now);
        self.cache.written(key, self.next_node_request);
        let home = self.ring.owner(Placement::Home(key).hash());
        if let Freshness::Ttl(ttl) = self.policy(&key.bucket).freshness
            && (via.is_none() || via != home)
        {
            self.detours.insert(key.clone(), Time(now.0 + ttl));
        }
    }

    /// Time passed: a node request unanswered past the timeout goes to the
    /// next rendezvous candidate, and its node is routed around for a while.
    pub fn on_tick(&mut self, now: Time) {
        self.now = self.now.max(now);
        self.suspects.retain(|_, until| *until > now);
        self.route_fetches.retain(|_, (_, until)| *until > now);
        self.detours.retain(|_, until| *until > now);
        self.hot.retain(|_, (_, until, _)| *until > now);
        let oldest = self
            .reads
            .values()
            .filter_map(|read| match read.stage {
                Stage::Home { order, .. } => Some(order),
                _ => None,
            })
            .min();
        self.cache.forget_writes_before(oldest);
        let timeout = self.config.node_timeout;
        let expired: Vec<NodeRequestId> = self
            .parts
            .iter()
            .filter(|(_, part)| part.answer.is_none() && part.sent.0 + timeout <= now.0)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            self.fail_over(now, id, None, true);
        }
        // A starting gateway's ring may be old: it asks for one before its
        // first read needs it.
        let due = self
            .unheard_asked
            .is_none_or(|at| now.0 >= at.0 + self.config.suspect_ttl);
        if !self.heard && due {
            self.unheard_asked = Some(now);
            self.find_ring(now);
        }
    }

    /// A node answered `from` with `head`. `s3_error` marks a 5xx that S3
    /// gave the node, which the client gets like any other answer of S3's:
    /// another node would only ask S3 again. Any other 5xx is the node's
    /// own failure, and the read goes to the next candidate.
    pub fn on_node_response(
        &mut self,
        now: Time,
        from: NodeRequestId,
        head: ResponseHead,
        meta: Option<ObjectMeta>,
        s3_error: bool,
    ) {
        self.now = self.now.max(now);
        let Some(part) = self.parts.get_mut(&from) else {
            return self.actions.push(Action::Discard { id: from });
        };
        // A driver delivers one answer per request; a repeat is ignored.
        if part.answer.is_some() {
            return;
        }
        if head.status >= 500 && !s3_error {
            // The node could not serve it; the next candidate may.
            self.actions.push(Action::Discard { id: from });
            return self.fail_over(now, from, Some(head), false);
        }
        let prefix = if head.status == 206 {
            let Ok(prefix) = part
                .what
                .accept_range(self.config.layout, &head, meta.as_ref())
            else {
                self.actions.push(Action::Discard { id: from });
                return self.fail_over(now, from, Some(ResponseHead::status(502)), false);
            };
            prefix
        } else {
            None
        };
        part.answer = Some(head.clone());
        let id = part.read;
        let read = self.reads.get_mut(&id).expect("a part's read exists");
        match &read.stage {
            Stage::Home { sent, order } => {
                if let Some(meta) = meta {
                    let (key, sent) = (read.request.key.clone(), *sent);
                    self.cache
                        .insert(key, CachedMeta::new(meta, sent, now), *order);
                }
                if let Some((client, ahead)) = prefix {
                    read.ahead = Some(ahead);
                    self.start(id, client, VecDeque::from([from]));
                    self.ask_ahead(id);
                } else {
                    self.start(id, head, VecDeque::from([from]));
                }
            }
            Stage::Parts { .. } if head.status != 206 => {
                // S3 refused the part: the client gets its answer, and
                // none of the rest.
                read.ahead = None;
                self.abandon_parts_except(id, from);
                self.start(id, head, VecDeque::from([from]));
            }
            // The response starts once its first part answers, and the
            // others' bodies follow in order. One that fails afterwards
            // ends the response early, and the client's retry reads again.
            Stage::Parts { head, parts } => {
                if parts
                    .front()
                    .is_some_and(|first| self.parts[first].answer.is_some())
                {
                    let (head, parts) = (head.clone(), parts.clone());
                    self.start(id, head, parts);
                }
            }
            // The rest of a body that ended early. It must be the bytes
            // asked for, since the response already started.
            Stage::Streaming { .. } if head.status != 206 => self.abort(id),
            Stage::Streaming { .. } => self.forward_next(id),
            Stage::Planning => unreachable!("a planning read has no parts"),
        }
    }

    /// The driver copied `copied` bytes of the body of the node's response
    /// to `from` into the client's response. A body that ended early is
    /// read from the next candidates, from where it stopped.
    pub fn on_forwarded(&mut self, now: Time, from: NodeRequestId, copied: u64) {
        self.now = self.now.max(now);
        let Some(part) = self.parts.remove(&from) else {
            return;
        };
        let id = part.read;
        let read = self.reads.get_mut(&id).expect("a part's read exists");
        let Stage::Streaming {
            parts,
            remaining,
            forwarding,
            aborted,
        } = &mut read.stage
        else {
            unreachable!("only a started response forwards");
        };
        assert_eq!(parts.pop_front(), Some(from), "forwarded out of order");
        *forwarding = false;
        *remaining = remaining.saturating_sub(copied);
        if *aborted {
            return self.abort(id);
        }
        let expected = part
            .answer
            .as_ref()
            .expect("forwarded answer")
            .content_length;
        if copied < expected {
            return self.resume(id, part, copied);
        }
        self.ask_ahead(id);
        if self.reads.contains_key(&id) {
            self.forward_next(id);
        }
    }
    /// The home answered with the object's metadata; the read goes to the
    /// blocks' owners.
    pub fn on_node_metadata(&mut self, now: Time, from: NodeRequestId, meta: ObjectMeta) {
        self.now = self.now.max(now);
        let Some(part) = self.parts.remove(&from) else {
            return;
        };
        let id = part.read;
        let read = self.reads.get_mut(&id).expect("a part's read exists");
        let Stage::Home { sent, order } = read.stage else {
            unreachable!("only the home answers with metadata");
        };
        read.stage = Stage::Planning;
        let key = read.request.key.clone();
        let cached = CachedMeta::new(meta, sent, now);
        self.cache.insert(key, cached.clone(), order);
        self.plan_with(id, &cached.meta);
    }

    /// The object changed while a node served part of the read: forget the
    /// metadata, tell the home, and plan again.
    pub fn on_node_stale(&mut self, now: Time, from: NodeRequestId) {
        self.now = self.now.max(now);
        let Some(part) = self.parts.remove(&from) else {
            return;
        };
        let id = part.read;
        // The next read of the key through the home reports the ETag, so
        // the home revalidates it.
        let key = self.reads[&id].request.key.clone();
        match part.what {
            What::Range { etag, .. } => self.cache.stale(&key, etag),
            What::Object(..) => self.cache.remove(&key),
        }
        if matches!(self.reads[&id].stage, Stage::Streaming { .. }) {
            return self.abort(id);
        }
        self.abandon_parts_except(id, from);
        let read = self.reads.get_mut(&id).expect("a part's read exists");
        read.retries += 1;
        read.stage = Stage::Planning;
        self.plan(now, id);
    }

    fn plan(&mut self, now: Time, id: ClientRequestId) {
        // Runs pending from an earlier plan belong to it.
        self.reads
            .get_mut(&id)
            .expect("a planned read exists")
            .ahead = None;
        let read = &self.reads[&id];
        let key = read.request.key.clone();
        let (arrived, policy) = (read.arrived, self.policy(&key.bucket));
        let detoured = self.detours.get(&key).is_some_and(|until| now < *until);
        let direct = read.retries >= STALE_RETRIES || detoured;
        let (ttl, purge_window) = (self.config.metadata_ttl, self.config.purge_window);
        if !direct && let Some(cached) = self.cache.fresh(&key, arrived, policy, ttl, purge_window)
        {
            let meta = cached.meta.clone();
            return self.plan_with(id, &meta);
        }
        let stale = self.cache.take_stale(&key);
        let read = self.reads.get_mut(&id).expect("planned read exists");
        let request = read.request.clone();
        read.stage = Stage::Home {
            sent: now,
            order: self.next_node_request,
        };
        let first_part = if !direct
            && request.method == Method::Get
            && request.range.is_none()
            && self.ring.members().len() == 1
        {
            (self.config.read_ahead / 2).max(1)
        } else {
            0
        };
        let read = Read::Object {
            request,
            stale,
            direct,
            first_part,
        };
        let placement = Placement::Home(&key).hash();
        match self.target(placement, &[]) {
            Some(node) => {
                self.dispatch(id, What::Object(read, placement), node, Vec::new());
            }
            None => {
                self.find_ring(now);
                self.respond(id, ResponseHead::status(503));
            }
        }
    }

    /// The ring named no node that could serve a read, and may name only
    /// nodes that are gone: the gateway asks for the ring elsewhere.
    pub fn find_ring(&mut self, now: Time) {
        let fetching = self
            .fetching_ring
            .is_some_and(|since| now.0 < since.0 + self.config.node_timeout);
        if !fetching {
            self.fetching_ring = Some(now);
            self.actions.push(Action::FindRing);
        }
    }

    /// Plans a read from known metadata: preconditions and heads are
    /// answered here, and each run of blocks with one placement becomes a
    /// part.
    fn plan_with(&mut self, id: ClientRequestId, meta: &ObjectMeta) {
        let request = self.reads[&id].request.clone();
        let (head, first, last) = match answer(&request, &meta.etag, meta.size, &meta.headers) {
            Answer::Head(head) => return self.respond(id, head),
            Answer::Body { head, first, last } => (head, first, last),
        };
        let mut ahead = Ahead {
            key: request.key,
            etag: meta.etag.clone(),
            size: meta.size,
            next: first,
            last,
            tried: Vec::new(),
        };
        let Some(parts) = self.window(id, &mut ahead, last - first + 1) else {
            self.find_ring(self.now);
            return self.respond(id, ResponseHead::status(503));
        };
        let read = self.reads.get_mut(&id).expect("planned read exists");
        read.stage = Stage::Parts { head, parts };
        read.ahead = (ahead.next <= last).then_some(ahead);
    }

    /// Only materialize placements in the current window. The difference
    /// between bytes left to forward and bytes left to plan is in flight.
    fn window(
        &mut self,
        id: ClientRequestId,
        ahead: &mut Ahead,
        remaining: u64,
    ) -> Option<VecDeque<NodeRequestId>> {
        let unasked = ahead.last - ahead.next + 1;
        let asked = remaining - unasked;
        let available = self.config.read_ahead.max(1).saturating_sub(asked);
        if available == 0 {
            return Some(VecDeque::new());
        }
        let first = ahead.next;
        ahead.next += available.min(unasked);
        let split = ahead.next <= ahead.last;
        let runs = self
            .config
            .layout
            .runs(&ahead.key, ahead.size, first, ahead.next - 1)
            .map(|(placement, start, end)| (placement.hash(), start, end))
            .collect();
        self.dispatch_runs(
            id,
            &ahead.key,
            &ahead.etag,
            ahead.size,
            runs,
            &ahead.tried,
            split,
        )
    }

    /// Asks for more of a streaming read's body as its window allows.
    fn ask_ahead(&mut self, id: ClientRequestId) {
        let read = self.reads.get_mut(&id).expect("a streaming read exists");
        let Stage::Streaming { remaining, .. } = read.stage else {
            return;
        };
        let Some(mut ahead) = read.ahead.take() else {
            return;
        };
        let dispatched = self.window(id, &mut ahead, remaining);
        let Some(dispatched) = dispatched else {
            return self.abort(id);
        };
        let read = self.reads.get_mut(&id).expect("a streaming read exists");
        if let Stage::Streaming { parts, .. } = &mut read.stage {
            parts.extend(dispatched);
        }
        if ahead.next <= ahead.last {
            read.ahead = Some(ahead);
        }
    }

    /// Sends runs of a version's bytes to their targets, one part per run
    /// of runs with one target; `None` if some run has no candidate left.
    /// While runs remain beyond the window, the read `split`s its parts at
    /// half the read-ahead window, so the next part is asked for while one
    /// streams.
    #[allow(clippy::too_many_arguments)]
    fn dispatch_runs(
        &mut self,
        id: ClientRequestId,
        key: &ObjectKey,
        etag: &ETag,
        size: u64,
        runs: Vec<Run>,
        tried: &[NodeId],
        split: bool,
    ) -> Option<VecDeque<NodeRequestId>> {
        let most = match split {
            true => (self.config.read_ahead / 2).max(1),
            false => u64::MAX,
        };
        let mut groups: Vec<(NodeId, Vec<Run>)> = Vec::new();
        for (placement, mut start, last) in runs {
            let node = self.spread(placement, tried)?;
            // A window may be smaller than one placement.
            while start <= last {
                let end = last.min(start.saturating_add(most - 1));
                let run = (placement, start, end);
                match groups.last_mut() {
                    Some((target, runs)) if *target == node && end - runs[0].1 < most => {
                        runs.push(run)
                    }
                    _ => groups.push((node, vec![run])),
                }
                start = end + 1;
            }
        }
        let parts = groups
            .into_iter()
            .map(|(node, runs)| {
                let what = What::Range {
                    key: key.clone(),
                    etag: etag.clone(),
                    size,
                    runs,
                };
                self.dispatch(id, what, node, tried.to_vec())
            })
            .collect();
        Some(parts)
    }

    /// The next of a hot placement's nodes, in turn, that is not in `tried`
    /// or suspected; otherwise the best candidate.
    fn spread(&mut self, placement: PlacementHash, tried: &[NodeId]) -> Option<NodeId> {
        let (suspects, down) = (&self.suspects, &self.down);
        if let Some((nodes, until, next)) = self.hot.get_mut(&placement)
            && *until > self.now
        {
            let count = nodes.len();
            for step in 0..count {
                let node = nodes[(*next + step) % count];
                let avoided = suspects.contains_key(&node) || down.contains(&node);
                if !tried.contains(&node) && !avoided {
                    *next = (*next + step + 1) % count;
                    return Some(node);
                }
            }
        }
        self.target(placement, tried)
    }

    /// The best candidate for `placement` not in `tried`, preferring nodes
    /// that are not suspected: usually the owner, found without ranking the
    /// whole ring.
    fn target(&self, placement: PlacementHash, tried: &[NodeId]) -> Option<NodeId> {
        let owner = self.ring.owner(placement)?;
        if !tried.contains(&owner) && !self.avoided(owner) {
            return Some(owner);
        }
        let candidates: Vec<NodeId> = self
            .ring
            .candidates(placement)
            .into_iter()
            .filter(|node| !tried.contains(node))
            .collect();
        let healthy = candidates.iter().find(|&&node| !self.avoided(node));
        healthy.or(candidates.first()).copied()
    }

    fn dispatch(
        &mut self,
        id: ClientRequestId,
        what: What,
        node: NodeId,
        tried: Vec<NodeId>,
    ) -> NodeRequestId {
        let node_request = NodeRequestId(self.next_node_request);
        self.next_node_request += 1;
        let mut read = what.read();
        // A node other than the home under this gateway's ring stands in
        // for the home, and reads S3 directly whatever its own ring says.
        if let (What::Object(_, placement), Read::Object { direct, .. }) = (&what, &mut read)
            && self.ring.owner(*placement) != Some(node)
        {
            *direct = true;
        }
        let part = Part {
            read: id,
            what,
            node,
            sent: self.now,
            tried,
            answer: None,
        };
        self.parts.insert(node_request, part);
        self.actions.push(Action::Send {
            node,
            id: node_request,
            read,
            request: id,
        });
        node_request
    }

    /// Resends a part whose node failed it, with `failure` if it answered,
    /// to the next rendezvous candidates. A `suspect` node, one that timed
    /// out or refused a connection, is routed around for a while. When no
    /// candidate is left, the client gets the failure, or a 503.
    fn fail_over(
        &mut self,
        now: Time,
        id: NodeRequestId,
        failure: Option<ResponseHead>,
        suspect: bool,
    ) {
        // An earlier failover in the same tick may have ended this read.
        let Some(part) = self.parts.remove(&id) else {
            return;
        };
        if failure.is_none() {
            self.actions.push(Action::Cancel { id });
        }
        if suspect {
            self.suspects
                .insert(part.node, Time(now.0 + self.config.suspect_ttl));
        }
        let mut tried = part.tried;
        tried.push(part.node);
        let replacements = match part.what {
            What::Object(read, placement) => self.target(placement, &tried).map(|node| {
                VecDeque::from([self.dispatch(
                    part.read,
                    What::Object(read, placement),
                    node,
                    tried,
                )])
            }),
            What::Range {
                key,
                etag,
                size,
                runs,
            } => self.dispatch_runs(part.read, &key, &etag, size, runs, &tried, false),
        };
        let Some(replacements) = replacements else {
            self.find_ring(now);
            if matches!(self.reads[&part.read].stage, Stage::Streaming { .. }) {
                return self.abort(part.read);
            }
            self.abandon_parts_except(part.read, id);
            let head = failure.unwrap_or_else(|| ResponseHead::status(503));
            return self.respond(part.read, head);
        };
        let read = self
            .reads
            .get_mut(&part.read)
            .expect("a part's read exists");
        if let Stage::Parts { parts, .. } | Stage::Streaming { parts, .. } = &mut read.stage
            && let Some(position) = parts.iter().position(|slot| *slot == id)
        {
            let mut after = parts.split_off(position);
            after.pop_front();
            parts.extend(replacements);
            parts.extend(after);
        }
    }

    /// Answers the client with `head` and no body, and ends the read.
    fn respond(&mut self, id: ClientRequestId, head: ResponseHead) {
        self.reads.remove(&id);
        self.actions.push(Action::Respond { request: id, head });
    }

    /// Starts the client's response with `head`, and a body from `parts`
    /// unless it has none.
    fn start(&mut self, id: ClientRequestId, head: ResponseHead, parts: VecDeque<NodeRequestId>) {
        let head_only = self.reads[&id].request.method == Method::Head;
        if head_only || head.content_length == 0 {
            self.abandon_parts(parts);
            return self.respond(id, head);
        }
        let remaining = head.content_length;
        self.actions.push(Action::Start { request: id, head });
        let read = self.reads.get_mut(&id).expect("a started read exists");
        read.stage = Stage::Streaming {
            parts,
            remaining,
            forwarding: false,
            aborted: false,
        };
        self.forward_next(id);
    }

    /// Forwards the next part's body once it has answered, and ends the
    /// read after the last: early, if the parts fell short of the head.
    fn forward_next(&mut self, id: ClientRequestId) {
        let read = self.reads.get_mut(&id).expect("a streaming read exists");
        let Stage::Streaming {
            parts,
            remaining,
            forwarding,
            ..
        } = &mut read.stage
        else {
            unreachable!("only a started response forwards");
        };
        if *forwarding {
            return;
        }
        let Some(&next) = parts.front() else {
            if *remaining == 0 {
                self.reads.remove(&id);
                return;
            }
            if read.ahead.is_some() {
                return self.ask_ahead(id);
            }
            return self.abort(id);
        };
        let Some(answer) = &self.parts[&next].answer else {
            return;
        };
        let len = answer.content_length;
        *forwarding = true;
        self.actions.push(Action::Forward {
            request: id,
            from: next,
            len,
        });
    }

    /// Asks the next candidates for the rest of a part whose body ended
    /// after `copied` bytes, from the same version.
    fn resume(&mut self, id: ClientRequestId, part: Part, copied: u64) {
        let answer = part.answer.expect("a forwarded part answered");
        let mut tried = part.tried;
        tried.push(part.node);
        let rest = match part.what {
            // Only a body of the bytes asked for can be resumed.
            What::Range { .. } if answer.status != 206 => None,
            What::Range {
                key,
                etag,
                size,
                runs,
            } => {
                let first = runs[0].1 + copied;
                let runs = runs
                    .into_iter()
                    .filter(|&(_, _, last)| last >= first)
                    .map(|(placement, start, last)| (placement, start.max(first), last))
                    .collect();
                Some((key, etag, size, runs))
            }
            // The home's answer names the version and where its body
            // starts; the rest comes from the blocks' owners.
            What::Object(read, _) => {
                let Read::Object { request, .. } = read else {
                    unreachable!("a home part reads an object");
                };
                let span = match (answer.status, answer.content_range) {
                    (200, None) => Some((0, answer.content_length)),
                    (206, Some(range)) => Some((range.first, range.size)),
                    _ => None,
                };
                let Some((etag, (start, size))) = answer.etag.zip(span) else {
                    return self.abort(id);
                };
                self.reads.get_mut(&id).expect("streaming read").ahead = Some(Ahead {
                    key: request.key,
                    etag,
                    size,
                    next: start + copied,
                    last: start + answer.content_length - 1,
                    tried,
                });
                return self.ask_ahead(id);
            }
        };
        let parts = rest.and_then(|(key, etag, size, runs)| {
            self.dispatch_runs(id, &key, &etag, size, runs, &tried, false)
        });
        let Some(parts) = parts else {
            return self.abort(id);
        };
        let read = self.reads.get_mut(&id).expect("a streaming read exists");
        let Stage::Streaming { parts: queue, .. } = &mut read.stage else {
            unreachable!("only a started response resumes");
        };
        for part in parts.into_iter().rev() {
            queue.push_front(part);
        }
    }

    /// Ends a started response early, once no forward is in progress.
    fn abort(&mut self, id: ClientRequestId) {
        let read = self.reads.get_mut(&id).expect("an aborted read exists");
        let Stage::Streaming {
            parts,
            forwarding,
            aborted,
            ..
        } = &mut read.stage
        else {
            unreachable!("only a started response ends early");
        };
        let in_progress = if *forwarding { parts.pop_front() } else { None };
        let rest = std::mem::take(parts);
        if let Some(part) = in_progress {
            parts.push_back(part);
            *aborted = true;
        }
        self.abandon_parts(rest);
        if in_progress.is_none() {
            self.reads.remove(&id);
            self.actions.push(Action::Abort { request: id });
        }
    }

    /// Release answered parts and stop unanswered exchanges.
    fn abandon_parts_except(&mut self, id: ClientRequestId, keep: NodeRequestId) {
        let Some(read) = self.reads.get(&id) else {
            return;
        };
        let Stage::Parts { parts, .. } = &read.stage else {
            return;
        };
        let others: Vec<NodeRequestId> =
            parts.iter().copied().filter(|&part| part != keep).collect();
        self.abandon_parts(others);
    }

    fn abandon_parts(&mut self, parts: impl IntoIterator<Item = NodeRequestId>) {
        for part in parts {
            if let Some(state) = self.parts.remove(&part) {
                self.actions.push(if state.answer.is_some() {
                    Action::Discard { id: part }
                } else {
                    Action::Cancel { id: part }
                });
            }
        }
    }

    fn policy(&self, bucket: &str) -> BucketPolicy {
        self.config
            .buckets
            .get(bucket)
            .copied()
            .unwrap_or(self.config.default_policy)
    }
}

#[derive(Clone, Debug)]
struct CachedMeta {
    meta: ObjectMeta,
    /// When the home confirmed the metadata with S3, or earlier: the
    /// gateway's request time less the metadata's age.
    validated: Validated,
    received: Time,
}

impl CachedMeta {
    fn new(meta: ObjectMeta, sent: Time, now: Time) -> CachedMeta {
        CachedMeta {
            validated: Validated::at(sent, meta.age),
            meta,
            received: now,
        }
    }
}

/// Object metadata by key, dropping the least recently used past capacity.
struct MetadataCache {
    capacity: usize,
    entries: BTreeMap<ObjectKey, Entry>,
    recency: BTreeMap<u64, ObjectKey>,
    next_use: u64,
    /// First dispatch eligible to cache a response after each write.
    /// Independent of LRU capacity and the resolution of the clock.
    writes: BTreeMap<ObjectKey, u64>,
}

struct Entry {
    meta: Option<CachedMeta>,
    /// An ETag a node found out of date, which the next read through the
    /// home reports.
    stale: Option<ETag>,
    used: u64,
}

impl MetadataCache {
    fn new(capacity: usize) -> MetadataCache {
        MetadataCache {
            capacity,
            entries: BTreeMap::new(),
            recency: BTreeMap::new(),
            next_use: 0,
            writes: BTreeMap::new(),
        }
    }

    /// The metadata for `key` if it may answer a request that arrived at
    /// `arrived`.
    fn fresh(
        &mut self,
        key: &ObjectKey,
        arrived: Time,
        policy: BucketPolicy,
        ttl: u64,
        purge_window: u64,
    ) -> Option<&CachedMeta> {
        let cached = self.entries.get(key)?.meta.as_ref()?;
        let fresh = match policy.freshness {
            Freshness::Immutable => cached.received.0 + purge_window >= arrived.0,
            Freshness::Ttl(bucket_ttl) => {
                cached.validated.age(arrived) <= bucket_ttl && cached.received.0 + ttl >= arrived.0
            }
        };
        if !fresh {
            return None;
        }
        self.touch(key);
        self.entries.get(key)?.meta.as_ref()
    }

    /// Stores metadata from the answer to a read sent at `sent`, unless a
    /// write or newer metadata superseded it.
    fn insert(&mut self, key: ObjectKey, meta: CachedMeta, sent: u64) {
        if self.writes.get(&key).is_some_and(|written| sent < *written) {
            return;
        }
        if let Some(Entry {
            meta: Some(current),
            ..
        }) = self.entries.get(&key)
            && current.validated > meta.validated
        {
            return;
        }
        self.put(key, Some(meta));
    }

    fn written(&mut self, key: &ObjectKey, next: u64) {
        self.writes.insert(key.clone(), next);
        self.remove(key);
    }

    /// Forgets writes that no read still in flight was sent before, given
    /// the oldest outstanding home dispatch.
    fn forget_writes_before(&mut self, oldest: Option<u64>) {
        match oldest {
            Some(oldest) => self.writes.retain(|_, written| *written > oldest),
            None => self.writes.clear(),
        }
    }

    fn remove(&mut self, key: &ObjectKey) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.meta = None;
        }
    }

    /// Forgets the key's metadata, whose version `etag` a node found out
    /// of date.
    fn stale(&mut self, key: &ObjectKey, etag: ETag) {
        self.put(key.clone(), None);
        if let Some(entry) = self.entries.get_mut(key) {
            entry.stale = Some(etag);
        }
    }

    fn take_stale(&mut self, key: &ObjectKey) -> Option<ETag> {
        self.entries.get_mut(key)?.stale.take()
    }

    fn put(&mut self, key: ObjectKey, meta: Option<CachedMeta>) {
        let mut stale = None;
        if let Some(entry) = self.entries.remove(&key) {
            self.recency.remove(&entry.used);
            stale = entry.stale;
        }
        let used = self.next_use;
        self.next_use += 1;
        self.recency.insert(used, key.clone());
        self.entries.insert(key, Entry { meta, stale, used });
        while self.entries.len() > self.capacity {
            let (_, oldest) = self.recency.pop_first().expect("over capacity");
            self.entries.remove(&oldest);
        }
    }

    fn touch(&mut self, key: &ObjectKey) {
        let next = self.next_use;
        self.next_use += 1;
        if let Some(entry) = self.entries.get_mut(key) {
            self.recency.remove(&entry.used);
            entry.used = next;
            self.recency.insert(next, key.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::Freshness;
    use crate::placement::Member;
    use std::num::NonZeroU32;

    fn gateway() -> Gateway {
        gateway_holding(16)
    }

    /// A gateway that keeps the metadata of `capacity` objects.
    fn gateway_holding(capacity: usize) -> Gateway {
        let members = (0..3)
            .map(|id| Member {
                id: NodeId(id),
                weight: NonZeroU32::MIN,
            })
            .collect();
        let policy = BucketPolicy {
            freshness: Freshness::Immutable,
            admit_on_first_read: false,
            warm_on_write: false,
        };
        let config = Config {
            layout: Layout::new(64, 1),
            default_policy: policy,
            buckets: BTreeMap::new(),
            metadata_capacity: capacity,
            metadata_ttl: 1_000,
            purge_window: 10_000,
            read_ahead: u64::MAX,
            node_timeout: 1_000,
            suspect_ttl: 100,
        };
        Gateway::new(Ring::new(1, members), config)
    }

    fn sends(actions: &[Action]) -> Vec<NodeRequestId> {
        actions
            .iter()
            .filter_map(|action| match action {
                Action::Send { id, .. } => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// A gateway fetches a ring whose version differs, one fetch at a time;
    /// a fetch that fails lets the next answer ask again.
    #[test]
    fn a_failed_ring_fetch_lets_the_next_answer_ask_again() {
        let mut gateway = gateway();
        let fetches = |gateway: &mut Gateway| {
            gateway
                .drain()
                .into_iter()
                .filter(|action| matches!(action, Action::FetchRing { .. }))
                .count()
        };
        gateway.on_ring_version(Time(10), NodeId(1), 7, 0);
        assert_eq!(fetches(&mut gateway), 1);
        gateway.on_ring_version(Time(20), NodeId(2), 7, 0);
        assert_eq!(fetches(&mut gateway), 0);
        gateway.on_ring_failed(Time(30));
        gateway.on_ring_version(Time(40), NodeId(2), 7, 0);
        assert_eq!(fetches(&mut gateway), 1);
        gateway.on_ring_version(Time(50), NodeId(1), 1, 0);
        assert_eq!(fetches(&mut gateway), 0);
    }

    /// An answer whose ring matches but whose down nodes differ also
    /// fetches the ring, and the ring's down nodes are routed around.
    #[test]
    fn a_change_in_down_nodes_fetches_the_ring() {
        let mut gateway = gateway();
        let ring = gateway.ring().clone();
        let fetches = |gateway: &mut Gateway| {
            gateway
                .drain()
                .into_iter()
                .filter(|action| matches!(action, Action::FetchRing { .. }))
                .count()
        };
        let down = vec![NodeId(2)];
        gateway.on_ring_version(Time(10), NodeId(1), ring.version(), down_version(&down));
        assert_eq!(fetches(&mut gateway), 1);
        gateway.on_ring(Time(20), ring.clone(), down.clone());
        gateway.on_ring_version(Time(30), NodeId(1), ring.version(), down_version(&down));
        assert_eq!(fetches(&mut gateway), 0);
        // A key whose home is node 2, which the gateway now tries last.
        let key = (0..)
            .map(|index| ObjectKey {
                bucket: "b".into(),
                key: format!("k{index}"),
            })
            .find(|key| ring.owner(Placement::Home(key).hash()) == Some(NodeId(2)))
            .expect("some key's home is node 2");
        assert_eq!(gateway.pass_candidates(&key).last(), Some(&NodeId(2)));
        // Node 2 answers, so it is up, whatever the ring said.
        gateway.on_ring_version(Time(40), NodeId(2), ring.version(), down_version(&down));
        assert_eq!(
            gateway.pass_candidates(&key),
            ring.candidates(Placement::Home(&key).hash())
        );
        // Another view of who is down fetches the ring once a suspect
        // window, 100 ms here.
        let other = down_version(&[NodeId(0)]);
        gateway.on_ring_version(Time(50), NodeId(1), ring.version(), other);
        assert_eq!(fetches(&mut gateway), 0);
        gateway.on_ring_version(Time(120), NodeId(1), ring.version(), other);
        assert_eq!(fetches(&mut gateway), 1);
    }

    #[test]
    fn a_new_gateway_preserves_age_from_before_startup() {
        let mut gateway = gateway_holding(1);
        gateway.config.default_policy.freshness = Freshness::Ttl(5_000);
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        gateway.on_request(Time(10), ClientRequestId(1), Request::head(key.clone()));
        let from = sends(&gateway.drain())[0];
        gateway.on_node_metadata(
            Time(11),
            from,
            ObjectMeta {
                etag: ETag("old".into()),
                size: 10,
                headers: vec![],
                age: 4_990,
            },
        );
        gateway.drain();
        gateway.on_request(Time(21), ClientRequestId(2), Request::head(key));
        assert_eq!(sends(&gateway.drain()).len(), 1);
    }

    /// An answer to a read sent before a write through the gateway never
    /// caches the key's metadata, even once other keys have taken the
    /// key's place in the cache.
    #[test]
    fn a_write_outlasts_its_key_leaving_the_cache() {
        let mut gateway = gateway_holding(1);
        let key = |name: &str| ObjectKey {
            bucket: "b".into(),
            key: name.into(),
        };
        let answer = |etag: &str| {
            let etag = ETag(format!("\"{etag}\""));
            let head = ResponseHead {
                status: 200,
                etag: Some(etag.clone()),
                content_range: None,
                content_length: 64,
                headers: Vec::new(),
            };
            let meta = ObjectMeta {
                etag,
                size: 64,
                headers: Vec::new(),
                age: 0,
            };
            (head, Some(meta))
        };
        let home_read = |actions: Vec<Action>| {
            actions.into_iter().find_map(|action| match action {
                Action::Send {
                    id,
                    read: Read::Object { .. },
                    ..
                } => Some(id),
                _ => None,
            })
        };
        gateway.on_request(Time(0), ClientRequestId(1), Request::head(key("k")));
        let racing = home_read(gateway.drain()).expect("the home is asked");
        let home = gateway.ring().owner(Placement::Home(&key("k")).hash());
        gateway.on_write(Time(0), &key("k"), home);
        gateway.on_tick(Time(1));
        gateway.on_request(Time(2), ClientRequestId(2), Request::head(key("other")));
        let other = home_read(gateway.drain()).expect("the home is asked");
        let (head, meta) = answer("other");
        gateway.on_node_response(Time(3), other, head, meta, false);
        gateway.drain();
        // The home's answer from before the write arrives last.
        let (head, meta) = answer("old");
        gateway.on_node_response(Time(4), racing, head, meta, false);
        gateway.drain();
        gateway.on_request(Time(5), ClientRequestId(3), Request::head(key("k")));
        assert!(home_read(gateway.drain()).is_some());
    }

    /// A read the home failed to answer goes to the next candidate marked
    /// direct, so that node reads S3 whatever its own ring says.
    #[test]
    fn a_read_sent_around_the_home_goes_direct() {
        let mut gateway = gateway();
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        gateway.on_request(Time(0), ClientRequestId(1), Request::get(key.clone()));
        let reads = |actions: Vec<Action>| -> Vec<(NodeId, bool)> {
            actions
                .into_iter()
                .filter_map(|action| match action {
                    Action::Send {
                        node,
                        read: Read::Object { direct, .. },
                        ..
                    } => Some((node, direct)),
                    _ => None,
                })
                .collect()
        };
        let home = gateway.ring().owner(Placement::Home(&key).hash()).unwrap();
        assert_eq!(reads(gateway.drain()), [(home, false)]);
        gateway.on_tick(Time(1_000));
        let [(stand_in, direct)] = reads(gateway.drain())[..] else {
            panic!("one read goes to the next candidate");
        };
        assert_ne!(stand_in, home);
        assert!(direct);
    }

    /// A node whose connection fails is routed around: its read goes to the
    /// next candidate at once, and so do later reads until the suspect
    /// window ends.
    #[test]
    fn a_node_that_refuses_a_connection_is_routed_around() {
        let mut gateway = gateway();
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let targets = |actions: Vec<Action>| -> Vec<(NodeRequestId, NodeId)> {
            actions
                .into_iter()
                .filter_map(|action| match action {
                    Action::Send { id, node, .. } => Some((id, node)),
                    _ => None,
                })
                .collect()
        };
        let home = gateway.ring().owner(Placement::Home(&key).hash()).unwrap();
        gateway.on_request(Time(0), ClientRequestId(1), Request::get(key.clone()));
        let [(id, node)] = targets(gateway.drain())[..] else {
            panic!("one read");
        };
        assert_eq!(node, home);
        gateway.on_node_unreachable(Time(1), id);
        let [(_, stand_in)] = targets(gateway.drain())[..] else {
            panic!("one read goes to the next candidate");
        };
        assert_ne!(stand_in, home);
        gateway.on_request(Time(2), ClientRequestId(2), Request::get(key.clone()));
        let [(_, next)] = targets(gateway.drain())[..] else {
            panic!("one read");
        };
        assert_ne!(next, home);
        // The suspect window is 100 ms.
        gateway.on_tick(Time(200));
        gateway.drain();
        gateway.on_request(Time(200), ClientRequestId(3), Request::get(key));
        let [(_, again)] = targets(gateway.drain())[..] else {
            panic!("one read");
        };
        assert_eq!(again, home);
    }

    /// A node answers the same request twice while the gateway forwards
    /// the first answer's body: the repeat changes nothing.
    #[test]
    fn a_repeated_answer_is_ignored() {
        let mut gateway = gateway();
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let client = ClientRequestId(1);
        gateway.on_request(Time(0), client, Request::get(key));
        let home = sends(&gateway.drain())[0];
        let head = ResponseHead {
            status: 200,
            etag: Some(ETag("\"v1\"".into())),
            content_range: None,
            content_length: 256,
            headers: Vec::new(),
        };
        gateway.on_node_response(Time(1), home, head.clone(), None, false);
        let forward = Action::Forward {
            request: client,
            from: home,
            len: 256,
        };
        assert_eq!(
            gateway.drain(),
            vec![
                Action::Start {
                    request: client,
                    head
                },
                forward
            ]
        );
        for status in [200, 503] {
            gateway.on_node_response(Time(2), home, ResponseHead::status(status), None, false);
            assert_eq!(gateway.drain(), Vec::new());
        }
        gateway.on_forwarded(Time(3), home, 256);
        assert_eq!(gateway.drain(), Vec::new());
        assert!(gateway.is_idle());
    }

    /// Until a node answers, a gateway asks for a ring once a suspect
    /// window, however its attempts fail.
    #[test]
    fn an_unheard_gateway_asks_for_a_ring_once_a_suspect_window() {
        let mut gateway = gateway();
        let finds = |gateway: &mut Gateway| {
            let actions = gateway.drain().into_iter();
            actions.filter(|action| *action == Action::FindRing).count()
        };
        gateway.on_tick(Time(0));
        assert_eq!(finds(&mut gateway), 1);
        gateway.on_ring_failed(Time(10));
        gateway.on_tick(Time(50));
        assert_eq!(finds(&mut gateway), 0);
        gateway.on_tick(Time(100));
        assert_eq!(finds(&mut gateway), 1);
        gateway.on_ring_version(Time(110), NodeId(0), gateway.ring().version(), 0);
        gateway.on_tick(Time(1_000));
        assert_eq!(finds(&mut gateway), 0);
    }

    #[test]
    fn a_home_prefix_must_match_the_offered_range_and_metadata() {
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let part = |first_part| {
            What::Object(
                Read::Object {
                    request: Request::get(key.clone()),
                    first_part,
                    stale: None,
                    direct: false,
                },
                Placement::Home(&key).hash(),
            )
        };
        let layout = Layout::new(64, 1);
        let meta = ObjectMeta {
            etag: ETag("v1".into()),
            size: 600,
            headers: vec![],
            age: 0,
        };
        let head = ResponseHead {
            status: 206,
            etag: Some(meta.etag.clone()),
            content_length: 128,
            content_range: Some(ContentRange {
                first: 0,
                last: 127,
                size: 600,
            }),
            headers: vec![],
        };
        for len in [0, 127, 129] {
            assert!(part(len).accept_range(layout, &head, Some(&meta)).is_err());
        }
        assert!(part(128).accept_range(layout, &head, None).is_err());
        let mut bad = head.clone();
        bad.etag = Some(ETag("other".into()));
        assert!(part(128).accept_range(layout, &bad, Some(&meta)).is_err());
        for (first, last, size) in [(0, 127, 601), (1, 128, 600), (0, 126, 600)] {
            let mut bad = head.clone();
            bad.content_range = Some(ContentRange { first, last, size });
            assert!(part(128).accept_range(layout, &bad, Some(&meta)).is_err());
        }
        let mut prefix = part(128);
        let (client, rest) = prefix
            .accept_range(layout, &head, Some(&meta))
            .unwrap()
            .unwrap();
        assert!(matches!(prefix, What::Range { .. }));
        assert_eq!(
            (client.status, client.content_length, client.content_range),
            (200, 600, None)
        );
        assert_eq!((rest.next, rest.last), (128, 599));
    }

    #[test]
    fn a_short_home_response_resumes_in_bounded_windows() {
        for (size, window, copied) in [(1 << 30, 64 << 20, 1 << 20), (1 << 40, 37, (1 << 39) + 3)] {
            let mut gateway = gateway();
            gateway.config.layout = Layout::new(1 << 20, 16);
            gateway.config.read_ahead = window;
            let id = ClientRequestId(1);
            gateway.on_request(
                Time(0),
                id,
                Request::get(ObjectKey {
                    bucket: "b".into(),
                    key: "k".into(),
                }),
            );
            let home = sends(&gateway.drain())[0];
            let failed = gateway.parts[&home].node;
            let etag = ETag("\"v1\"".into());
            let head = ResponseHead {
                content_length: size,
                etag: Some(etag.clone()),
                ..ResponseHead::status(200)
            };
            gateway.on_node_response(Time(1), home, head, None, false);
            gateway.drain();
            gateway.on_forwarded(Time(2), home, copied);
            let mut next = copied;
            for action in gateway.drain() {
                if let Action::Send {
                    node,
                    read: Read::Range(range),
                    ..
                } = action
                {
                    assert_ne!(node, failed);
                    assert_eq!(range.etag, etag);
                    assert_eq!(range.first, next);
                    next = range.last + 1;
                }
            }
            assert_eq!(next - copied, window);
            assert_eq!(gateway.reads[&id].ahead.as_ref().unwrap().next, next);
            gateway.on_cancel(id);
            assert!(gateway.parts.is_empty());
        }
    }

    /// With one owner, a read-ahead window goes out as parts of at most half
    /// the window while more remains beyond it, so the next part is asked
    /// for while one streams; a body the window holds goes out whole.
    #[test]
    fn one_owners_window_goes_out_in_halves_while_more_remains() {
        let member = Member {
            id: NodeId(0),
            weight: NonZeroU32::MIN,
        };
        let config = Config {
            read_ahead: 256,
            ..gateway().config
        };
        let mut gateway = Gateway::new(Ring::new(1, vec![member]), config);
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let etag = ETag("\"v1\"".into());
        gateway.on_request(Time(0), ClientRequestId(1), Request::head(key.clone()));
        let home = sends(&gateway.drain())[0];
        let meta = ObjectMeta {
            etag: etag.clone(),
            size: 1_024,
            headers: Vec::new(),
            age: 0,
        };
        gateway.on_node_metadata(Time(1), home, meta);
        gateway.drain();
        let spans = |actions: Vec<Action>| -> Vec<(NodeRequestId, u64, u64)> {
            actions
                .into_iter()
                .filter_map(|action| match action {
                    Action::Send {
                        id,
                        read: Read::Range(range),
                        ..
                    } => Some((id, range.first, range.last)),
                    _ => None,
                })
                .collect()
        };
        gateway.on_request(Time(2), ClientRequestId(2), Request::get(key));
        let parts = spans(gateway.drain());
        let asked: Vec<(u64, u64)> = parts
            .iter()
            .map(|&(_, first, last)| (first, last))
            .collect();
        assert_eq!(asked, [(0, 127), (128, 255)]);
        for &(id, first, last) in &parts {
            let answer = ResponseHead {
                status: 206,
                etag: Some(etag.clone()),
                content_range: Some(ContentRange {
                    first,
                    last,
                    size: 1_024,
                }),
                content_length: last - first + 1,
                headers: Vec::new(),
            };
            gateway.on_node_response(Time(3), id, answer, None, false);
        }
        gateway.drain();
        // The first part forwarded, the window has room for the next.
        gateway.on_forwarded(Time(4), parts[0].0, 128);
        let next: Vec<(u64, u64)> = spans(gateway.drain())
            .into_iter()
            .map(|(_, first, last)| (first, last))
            .collect();
        assert_eq!(next, [(256, 383)]);
        // A body the window holds whole goes out as one part.
        let request = Request {
            range: Some(crate::s3::ByteRange::Inclusive {
                first: 0,
                last: 255,
            }),
            ..Request::get(ObjectKey {
                bucket: "b".into(),
                key: "k".into(),
            })
        };
        gateway.on_request(Time(5), ClientRequestId(3), request);
        let whole: Vec<(u64, u64)> = spans(gateway.drain())
            .into_iter()
            .map(|(_, first, last)| (first, last))
            .collect();
        assert_eq!(whole, [(0, 255)]);
    }

    /// A response starts once its first part answers, while the others are
    /// on their way, so a large read's first byte waits for one node.
    #[test]
    fn a_response_starts_on_its_first_parts_answer() {
        let mut gateway = gateway();
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let etag = ETag("\"v1\"".into());
        gateway.on_request(Time(0), ClientRequestId(1), Request::head(key.clone()));
        let home = sends(&gateway.drain())[0];
        let meta = ObjectMeta {
            etag: etag.clone(),
            size: 256,
            headers: Vec::new(),
            age: 0,
        };
        gateway.on_node_metadata(Time(1), home, meta);
        gateway.drain();
        let client = ClientRequestId(2);
        gateway.on_request(Time(2), client, Request::get(key));
        let parts = sends(&gateway.drain());
        assert!(parts.len() > 1, "the read asks several nodes: {parts:?}");
        let (first, last) = match &gateway.parts[&parts[0]].what {
            What::Range { runs, .. } => (runs[0].1, runs[runs.len() - 1].2),
            What::Object(..) => unreachable!("a read of known metadata asks for ranges"),
        };
        let answer = ResponseHead {
            status: 206,
            etag: Some(etag),
            content_range: Some(ContentRange {
                first,
                last,
                size: 256,
            }),
            content_length: last - first + 1,
            headers: Vec::new(),
        };
        gateway.on_node_response(Time(3), parts[0], answer, None, false);
        let actions = gateway.drain();
        assert!(
            matches!(actions.first(), Some(Action::Start { request, .. }) if *request == client),
            "{actions:?}"
        );
        assert_eq!(
            actions.get(1),
            Some(&Action::Forward {
                request: client,
                from: parts[0],
                len: last - first + 1,
            })
        );
        gateway.on_cancel(client);
        let releases = gateway.drain();
        assert_eq!(releases.len(), parts.len() - 1);
        assert!(releases.iter().all(|a| matches!(a, Action::Cancel { .. })));
        gateway.on_forwarded(Time(4), parts[0], last - first + 1);
        assert!(gateway.drain().is_empty());
        assert!(gateway.is_idle());
    }

    #[test]
    fn cancellation_and_timeout_release_unanswered_exchanges() {
        for timeout in [false, true] {
            let mut gateway = gateway();
            let key = ObjectKey {
                bucket: "b".into(),
                key: "k".into(),
            };
            let id = ClientRequestId(1);
            gateway.on_request(Time(0), id, Request::get(key));
            let part = sends(&gateway.drain())[0];
            if timeout {
                gateway.on_tick(Time(1001));
            }
            gateway.on_cancel(id);
            let actions = gateway.drain();
            assert!(actions.contains(&Action::Cancel { id: part }));
            assert!(gateway.is_idle());
            gateway.on_forwarded(Time(1002), part, 0);
            gateway.on_node_response(Time(1003), part, ResponseHead::status(200), None, false);
            assert_eq!(gateway.drain(), [Action::Discard { id: part }]);
        }
    }

    /// A node answers a part with other bytes than it asked for, as a node
    /// on another layout might. The gateway reads the part from the next
    /// candidate instead of forwarding a body of the wrong length.
    #[test]
    fn a_part_answered_with_other_bytes_goes_to_the_next_candidate() {
        let mut gateway = gateway();
        let key = ObjectKey {
            bucket: "b".into(),
            key: "k".into(),
        };
        let etag = ETag("\"v1\"".into());
        gateway.on_request(Time(0), ClientRequestId(1), Request::head(key.clone()));
        let home = sends(&gateway.drain())[0];
        let meta = ObjectMeta {
            etag: etag.clone(),
            size: 256,
            headers: Vec::new(),
            age: 0,
        };
        gateway.on_node_metadata(Time(1), home, meta);
        gateway.drain();
        let request = Request {
            range: Some(crate::s3::ByteRange::Inclusive { first: 0, last: 9 }),
            ..Request::get(key)
        };
        gateway.on_request(Time(2), ClientRequestId(2), request);
        let part = sends(&gateway.drain())[0];
        let wrong = ResponseHead {
            status: 206,
            etag: Some(etag),
            content_range: Some(ContentRange {
                first: 0,
                last: 4,
                size: 256,
            }),
            content_length: 5,
            headers: Vec::new(),
        };
        gateway.on_node_response(Time(3), part, wrong, None, false);
        let actions = gateway.drain();
        assert_eq!(actions[0], Action::Discard { id: part });
        assert!(matches!(actions[1], Action::Send { id, .. } if id != part));
    }
}
