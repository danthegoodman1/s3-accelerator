//! Accepts S3 clients, authenticates and authorizes each request, and serves
//! `GetObject` and `HeadObject` through the core. A storage node signs
//! other operations for S3. Cache-only buckets route directly to their home.

use crate::admin::{self, Admin, GatewayLoop, Observed};
use crate::cache_only;
use crate::clients::{Clients, Credential};
use crate::config::{Access, Config};
use crate::disk::Disk;
use crate::gateway_engine::{Event, GatewayEngine, Shared, SharedGateway};
use crate::http::{self, Connection, Framing, RequestHead, Response};
use crate::http::{etag_condition, format_content_range, header, parse_range, split_path};
use crate::log;
use crate::lookups::Unresolved;
use crate::membership_engine::{self, GossipKey};
use crate::metrics::{Link, Metrics, NodeFailure, Operation, Side};
use crate::node_engine::{self, NodeEngine};
use crate::origin;
use crate::origins::Origins;
use crate::passthrough::{self, ToNode};
use crate::peers::{self, Exchanged, Peers};
use crate::protocol::{self, NodeAnswer, NodeRequest, RequestId};
use crate::sigv4::{self, AuthError, Credentials, Signable};
use crate::sqs::Queue;
use crate::tls::{self, Connector, Tls};
use crate::zero_copy::{self, Short};
use bytes::Bytes;
use percent_encoding::percent_decode_str;
use s3_accelerator_core::Time;
use s3_accelerator_core::membership::{Membership, Peer};
use s3_accelerator_core::node::Node;
use s3_accelerator_core::placement::NodeId;
use s3_accelerator_core::s3::{Method, ObjectKey, Request, ResponseHead};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::io;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{mpsc, oneshot, watch};

/// What one gateway event loop serves its clients with.
struct Context {
    gateway: SharedGateway,
    metrics: Arc<Metrics>,
    /// The state that gives each client request a random ID.
    request_ids: Cell<u64>,
    clients: Rc<Clients>,
    /// Domains the gateway takes virtual-hosted-style requests for.
    domains: Vec<String>,
    cache_only: BTreeSet<String>,
}

/// The largest `DeleteObjects` body the gateway reads: S3 takes at most
/// 1,000 keys of at most 1,024 bytes each.
const MAX_DELETE_BODY: u64 = 8 << 20;

pub async fn serve(config: Config) -> io::Result<()> {
    let mut listeners = Listeners::default();
    if let Some(admin) = &config.admin {
        let listener = http::listen(&admin.listen).await?;
        log!(Info, "admin listening", address = listener.local_addr()?);
        listeners.admin = Some(listener);
    }
    if let Some(gateway) = &config.gateway {
        let listener = http::listen(&gateway.listen).await?;
        log!(Info, "gateway listening", address = listener.local_addr()?);
        listeners.gateway = Some(listener);
    }
    if let Some(node) = &config.node {
        let address = &config.addresses()[&NodeId(node.id)];
        let listener = http::listen(address).await?;
        // Connections it accepts inherit the timers from their handshake on.
        peers::cluster_timers(&listener, config.cluster.tcp);
        log!(
            Info,
            "node listening",
            node = node.id,
            address = listener.local_addr()?
        );
        listeners.node = Some(listener);
    }
    let mut terminate = signal(SignalKind::terminate())?;
    let stop = async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    let mut user1 = signal(SignalKind::user_defined1())?;
    let leave = async move {
        user1.recv().await;
    };
    run_with(config, listeners, stop, leave).await
}

/// Where a process's gateway takes S3 clients, its node takes gateways,
/// and its admin listener takes scrapes and health checks.
#[derive(Default)]
pub struct Listeners {
    pub gateway: Option<TcpListener>,
    pub node: Option<TcpListener>,
    pub admin: Option<TcpListener>,
}

/// Serves the gateway and node the config names on `listeners` until `stop`
/// completes; the node then waits for work in progress and shuts its disk
/// down cleanly. Runs on a `LocalSet`.
pub async fn run(
    config: Config,
    listeners: Listeners,
    stop: impl Future<Output = ()> + 'static,
) -> io::Result<()> {
    run_with(config, listeners, stop, std::future::pending()).await
}

/// As `run`, and once `leave` completes, the node leaves the cluster: it
/// drops out of every ring, serves its blocks to their new owners through
/// the fallback window, and then stops.
pub async fn run_with(
    config: Config,
    listeners: Listeners,
    stop: impl Future<Output = ()> + 'static,
    leave: impl Future<Output = ()> + 'static,
) -> io::Result<()> {
    // The first concurrent uploads open sockets and staging files. Growing
    // Linux's shared descriptor table then can stall unrelated S3 reads
    // for an RCU grace period. Grow it once before serving, leaving no
    // extra descriptor open. Smaller process limits are fine.
    if config.cache_only.is_some()
        && let Some(listener) = listeners.gateway.as_ref().or(listeners.node.as_ref())
    {
        let _ = rustix::io::fcntl_dupfd_cloexec(listener, 1023);
    }
    let config = Arc::new(config);
    let secret: Rc<str> = config.cluster.secret.as_str().into();
    let client_tls = config
        .gateway
        .as_ref()
        .and_then(|gateway| gateway.tls.as_ref());
    let wants_kernel = client_tls.is_some_and(|tls| tls.kernel)
        || config.cluster.tls.as_ref().is_some_and(|tls| tls.kernel);
    let kernel = Arc::new(tls::kernel(wants_kernel).await);
    let (members, connector) = match &config.cluster.tls {
        Some(tls) => {
            let kernel = kernel.as_ref().as_ref().filter(|_| tls.kernel);
            let members = Rc::new(Tls::members(tls, kernel)?);
            (Some(members), Some(Connector::new(tls, kernel)?))
        }
        None => (None, None),
    };
    let clients = match client_tls {
        Some(tls) => {
            let kernel = kernel.as_ref().as_ref().filter(|_| tls.kernel);
            Some(Arc::new(Tls::clients(tls, kernel)?))
        }
        None => None,
    };
    let peers = Peers::new(
        config.addresses(),
        secret.clone(),
        connector,
        config.cluster.tcp,
    );
    let admin = Admin::new(config.node.is_some());
    // One connection pool for origins and the metadata service.
    let http = origin::client();
    let metrics = admin.metrics.clone();
    let admin_listener = listeners
        .admin
        .map(|listener| tokio::task::spawn_local(admin::serve(listener, admin.clone())));
    let delays = tokio::task::spawn_local(measure_loop_delay(metrics.clone()));
    let (stopping, stopped) = watch::channel(false);
    let stopping = Rc::new(stopping);
    let stopper = stopping.clone();
    let stopping_admin = admin.clone();
    tokio::task::spawn_local(async move {
        stop.await;
        stopping_admin.stopping();
        let _ = stopper.send(true);
    });
    let node = match (&config.node, listeners.node) {
        (Some(node), Some(listener)) => {
            let queue = match &config.events {
                Some(events) => {
                    // Checked: the queue has credentials and a region of
                    // its own, or the default origin's.
                    let origin = config.origin.as_ref();
                    let region = events
                        .region
                        .as_ref()
                        .or(origin.map(|origin| &origin.region))
                        .expect("checked: the queue has a region");
                    let credentials = match (&events.access_key_id, &events.secret_access_key) {
                        (Some(id), Some(secret)) => Credentials {
                            access_key_id: id.clone(),
                            secret_access_key: secret.clone(),
                        },
                        _ => {
                            let origin = origin.expect("checked: the queue has credentials");
                            Credentials {
                                access_key_id: origin.access_key_id.clone(),
                                secret_access_key: origin.secret_access_key.clone(),
                            }
                        }
                    };
                    let queue = Queue::new(&events.queue_url, region, credentials)?;
                    let visibility = Duration::from_secs(events.visibility_timeout_s);
                    Some((Rc::new(queue), visibility))
                }
                None => None,
            };
            let origins = Rc::new(Origins::new(&config, http.clone(), metrics.clone()));
            admin.origins(origins.clone());
            let node_config = config.cache.node_config();
            let opening = Instant::now();
            // Both disk I/O and the index rebuild leave the loop free for
            // health probes. The recovered node moves to its owner once.
            let id = NodeId(node.id);
            let ring = config.ring();
            let dir = node.data_dir.clone();
            let (disk, mut recovered, records, table, index) =
                tokio::task::spawn_blocking(move || {
                    let (disk, recovery) = Disk::open(Path::new(&dir), node_config.store)?;
                    let table = opening.elapsed();
                    let building = Instant::now();
                    let records = recovery.records.len();
                    let recovered = Node::recover(
                        id,
                        ring,
                        node_config,
                        recovery.records,
                        recovery.metadata,
                        recovery.purges,
                    );
                    Ok::<_, io::Error>((disk, recovered, records, table, building.elapsed()))
                })
                .await
                .map_err(io::Error::other)??;
            log!(
                Info,
                "recovered the store",
                node = node.id,
                records = records,
                table_seconds = format!("{:.3}", table.as_secs_f64()),
                index_seconds = format!("{:.3}", index.as_secs_f64()),
                seconds = format!("{:.3}", opening.elapsed().as_secs_f64())
            );
            let me = config
                .peers()
                .into_iter()
                .find(|peer| peer.id == node.id)
                .map(|peer| Peer {
                    run: disk.run(),
                    ..peer
                })
                .expect("a node is in cluster.nodes");
            // A node whose disk shows an earlier run forgot the changes it
            // had learned of then.
            if disk.run() > 1 {
                recovered.restarted(Time(0));
            }
            let disk = Arc::new(disk);
            disk.start_journal();
            let engine = NodeEngine::new(recovered, origins, peers.clone(), disk, metrics.clone());
            if let Some(local) = &config.cache_only {
                let local = local.clone();
                let directory = Path::new(&node.data_dir).join("cache-only");
                let storage = tokio::task::spawn_blocking(move || {
                    cache_only::Storage::open(directory, local)
                })
                .await
                .map_err(io::Error::other)??;
                engine.borrow_mut().cache_only = Some(Rc::new(storage));
            }
            admin.recovered(engine.clone());
            let address = &config.addresses()[&id];
            let own = tokio::net::lookup_host(address.as_str())
                .await?
                .next()
                .ok_or_else(|| io::Error::other(format!("{address} does not resolve")))?;
            let socket = UdpSocket::bind(own).await?;
            let started = Instant::now();
            let membership = Membership::new(
                Time(0),
                me,
                &config.peers(),
                config.cluster.membership.config(),
                random_seed(),
            );
            let seeds: Vec<NodeId> = config.addresses().into_keys().collect();
            let fallback_window = Duration::from_millis(config.cache.fallback_window_ms);
            let gossip_key = GossipKey::new(&config.cluster.secret);
            let (engine_for_membership, peers) = (engine.clone(), peers.clone());
            let stopper = stopping.clone();
            let joining = admin.clone();
            tokio::task::spawn_local(async move {
                let membership = membership_engine::run(
                    started,
                    membership,
                    engine_for_membership,
                    peers,
                    socket,
                    seeds,
                    gossip_key,
                )
                .await;
                joining.joined();
                leave.await;
                joining.leaving();
                log!(Info, "leaving the cluster");
                membership_engine::start_leaving(&membership);
                tokio::time::sleep(fallback_window).await;
                membership_engine::leave(&membership);
                let _ = stopper.send(true);
            });
            if let Some((queue, visibility)) = queue {
                let engine = engine.clone();
                tokio::task::spawn_local(node_engine::take_events(engine, queue, visibility));
            }
            let stop = stopped_signal(stopped.clone());
            Some(tokio::task::spawn_local(node_engine::serve(
                listener,
                members,
                engine,
                secret.clone(),
                stop,
            )))
        }
        _ => None,
    };
    if let (Some(gateway), Some(listener)) = (&config.gateway, listeners.gateway) {
        let loops = spawn_loops(gateway.threads(), &config, &kernel, clients, &stopped)?;
        let handles = loops.iter().map(|each| each.handle.clone()).collect();
        let client_token = config
            .metadata
            .as_ref()
            .map(|metadata| metadata.token.clone());
        admin.serving(handles, client_token);
        accept_clients(listener, &loops, stopped_signal(stopped)).await;
        for each in loops {
            drop(each.connections);
            let _ = tokio::task::spawn_blocking(move || each.thread.join()).await;
        }
    }
    let stopped = match node {
        Some(node) => node.await.map_err(io::Error::other)?,
        None => Ok(()),
    };
    delays.abort();
    if let Some(admin_listener) = admin_listener {
        admin_listener.abort();
    }
    stopped
}

/// How often the event loop's delay is measured.
const DELAY_PERIOD: Duration = Duration::from_millis(100);

/// Measures how late the event loop runs a timer, for as long as it runs.
async fn measure_loop_delay(metrics: Arc<Metrics>) {
    loop {
        let due = Instant::now() + DELAY_PERIOD;
        tokio::time::sleep_until(due.into()).await;
        metrics.loop_delay(due.elapsed());
    }
}

impl Context {
    /// A random ID for the next client request: splitmix64 over a seeded
    /// counter, since the IDs need no secrecy.
    fn next_request_id(&self) -> RequestId {
        let state = self.request_ids.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        self.request_ids.set(state);
        let mut id = state;
        id = (id ^ (id >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        id = (id ^ (id >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        RequestId(id ^ (id >> 31))
    }
}

/// A seed for membership's random choices, which need no secrecy.
fn random_seed() -> u64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_nanos() as u64);
    nanos ^ (u64::from(std::process::id()) << 32)
}

/// Completes once `run`'s stop has.
async fn stopped_signal(mut stopped: watch::Receiver<bool>) {
    let _ = stopped.wait_for(|stopped| *stopped).await;
}

/// A gateway event loop, as the thread that accepts clients holds it.
struct Loop {
    /// Takes the connections the loop serves, and counts those still open.
    connections: mpsc::UnboundedSender<std::net::TcpStream>,
    open: Arc<AtomicUsize>,
    handle: GatewayLoop,
    thread: std::thread::JoinHandle<()>,
}

/// What a gateway event loop starts with.
struct LoopStart {
    config: Arc<Config>,
    connector: Option<Connector>,
    tls: Option<Arc<Tls>>,
    metrics: Arc<Metrics>,
    observed: Arc<Mutex<Observed>>,
    open: Arc<AtomicUsize>,
    incoming: mpsc::UnboundedReceiver<std::net::TcpStream>,
    forgotten: mpsc::UnboundedReceiver<(String, oneshot::Sender<()>)>,
    /// What the gateway's other loops share with this one, and how this one
    /// reaches them.
    shared: mpsc::UnboundedReceiver<Shared>,
    siblings: Vec<mpsc::UnboundedSender<Shared>>,
    /// Lookups of clients under way, which every loop counts.
    client_lookups: Arc<AtomicUsize>,
    stopped: watch::Receiver<bool>,
    request_ids: u64,
}

/// Starts `threads` gateway event loops, each on a thread of its own with
/// its own gateway core, node connections and cache of clients.
fn spawn_loops(
    threads: usize,
    config: &Arc<Config>,
    kernel: &Arc<Option<ktls::CompatibleCiphers>>,
    tls: Option<Arc<Tls>>,
    stopped: &watch::Receiver<bool>,
) -> io::Result<Vec<Loop>> {
    let (sharing, shared): (Vec<_>, Vec<_>) =
        (0..threads).map(|_| mpsc::unbounded_channel()).unzip();
    let client_lookups = Arc::new(AtomicUsize::new(0));
    let mut loops = Vec::new();
    for (index, shared) in shared.into_iter().enumerate() {
        let siblings = sharing
            .iter()
            .enumerate()
            .filter(|&(other, _)| other != index)
            .map(|(_, sender)| sender.clone())
            .collect();
        let connector = match &config.cluster.tls {
            Some(cluster) => {
                let kernel = kernel.as_ref().as_ref().filter(|_| cluster.kernel);
                Some(Connector::new(cluster, kernel)?)
            }
            None => None,
        };
        let (connections, incoming) = mpsc::unbounded_channel();
        let (forget, forgotten) = mpsc::unbounded_channel();
        let open = Arc::new(AtomicUsize::new(0));
        let metrics = Arc::new(Metrics::default());
        let observed = Arc::new(Mutex::new(Observed::default()));
        let start = LoopStart {
            config: config.clone(),
            connector,
            tls: tls.clone(),
            metrics: metrics.clone(),
            observed: observed.clone(),
            open: open.clone(),
            incoming,
            forgotten,
            shared,
            siblings,
            client_lookups: client_lookups.clone(),
            stopped: stopped.clone(),
            request_ids: random_seed() ^ index as u64,
        };
        let thread = std::thread::Builder::new()
            .name(format!("gateway-{index}"))
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("a runtime");
                tokio::task::LocalSet::new().block_on(&runtime, serve_loop(start));
            })?;
        loops.push(Loop {
            connections,
            open,
            handle: GatewayLoop {
                metrics,
                observed,
                forget,
            },
            thread,
        });
    }
    Ok(loops)
}

/// Takes S3 clients' connections on `listener` until `stop` completes, and
/// hands each to the loop with the fewest open, so a few connections spread
/// across the loops as evenly as many do.
async fn accept_clients(listener: TcpListener, loops: &[Loop], stop: impl Future<Output = ()>) {
    tokio::pin!(stop);
    let mut next = 0;
    loop {
        let stream = tokio::select! {
            stream = http::accept(&listener, "client") => stream,
            () = &mut stop => break,
        };
        // A socket that refuses the option still serves, only slower.
        let _ = stream.set_nodelay(true);
        let Ok(stream) = stream.into_std() else {
            continue;
        };
        // Ties go to the first loop after the last one chosen. A loop that
        // stopped takes no more, and the next takes its connection.
        let mut stream = stream;
        for _ in 0..loops.len() {
            let chosen = (0..loops.len())
                .map(|offset| (next + offset) % loops.len())
                .min_by_key(|&index| loops[index].open.load(Ordering::Relaxed))
                .expect("a gateway runs a loop");
            next = chosen + 1;
            let chosen = &loops[chosen];
            chosen.open.fetch_add(1, Ordering::Relaxed);
            match chosen.connections.send(stream) {
                Ok(()) => break,
                Err(returned) => {
                    chosen.open.store(usize::MAX / 2, Ordering::Relaxed);
                    stream = returned.0;
                }
            }
        }
    }
}

/// A connection a loop holds, counted among its open ones until it ends,
/// however it ends.
struct Opened(Arc<AtomicUsize>);

impl Drop for Opened {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Runs a gateway event loop until the process stops: serves the
/// connections the acceptor hands it, applies its siblings' writes and the
/// metadata service's invalidations, and publishes its ring and readiness
/// each tick.
async fn serve_loop(start: LoopStart) {
    let LoopStart {
        config,
        connector,
        tls,
        metrics,
        observed,
        open,
        mut incoming,
        mut forgotten,
        mut shared,
        siblings,
        client_lookups,
        stopped,
        request_ids,
    } = start;
    let delays = tokio::task::spawn_local(measure_loop_delay(metrics.clone()));
    let secret: Rc<str> = config.cluster.secret.as_str().into();
    let peers = Peers::new(config.addresses(), secret, connector, config.cluster.tcp);
    let gateway = GatewayEngine::new(
        config.ring(),
        config.cache.gateway_config(),
        peers,
        metrics.clone(),
        siblings,
    );
    let clients = Clients::new(&config, origin::client(), metrics.clone(), client_lookups);
    let clients = Rc::new(clients);
    let forgetting = clients.clone();
    tokio::task::spawn_local(async move {
        while let Some((access_key_id, done)) = forgotten.recv().await {
            forgetting.forget(&access_key_id);
            let _ = done.send(());
        }
    });
    let taking = gateway.clone();
    tokio::task::spawn_local(async move {
        while let Some(shared) = shared.recv().await {
            GatewayEngine::take_shared(&taking, shared);
        }
    });
    let ticking = gateway.clone();
    let ticker = tokio::task::spawn_local(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100));
        loop {
            interval.tick().await;
            GatewayEngine::tick(&ticking);
            let (ring, heard) = GatewayEngine::observe(&ticking);
            *observed.lock().unwrap_or_else(PoisonError::into_inner) = Observed { ring, heard };
        }
    });
    let domains = config
        .gateway
        .as_ref()
        .map(|gateway| gateway.domains.clone())
        .unwrap_or_default();
    let context = Rc::new(Context {
        gateway,
        metrics,
        request_ids: Cell::new(request_ids),
        clients,
        domains,
        cache_only: config.cache_only_buckets(),
    });
    let stop = stopped_signal(stopped);
    tokio::pin!(stop);
    loop {
        let stream = tokio::select! {
            stream = incoming.recv() => stream,
            () = &mut stop => None,
        };
        let Some(stream) = stream else {
            break;
        };
        let (context, tls, opened) = (context.clone(), tls.clone(), Opened(open.clone()));
        tokio::task::spawn_local(async move {
            let _opened = opened;
            if let Ok(stream) = TcpStream::from_std(stream) {
                let accepted = tls::accept(tls.as_deref(), stream, &context.metrics, Link::Client);
                if let Some(connection) = accepted.await
                    && let Err(error) = serve_connection(connection, &context).await
                {
                    log!(Debug, "a client connection failed", error = error);
                }
            }
        });
    }
    ticker.abort();
    delays.abort();
}

async fn serve_connection(mut connection: Connection, context: &Context) -> io::Result<()> {
    while let Some(head) = connection.read_head().await? {
        let arrived = Instant::now();
        let id = context.next_request_id();
        connection.set_request_id(id);
        let host = header(&head.headers, "host");
        let operation = Operation::of(&head, virtual_bucket(host, &context.domains).is_some());
        let served = serve_request(&mut connection, &head, context).await;
        if let Some(answered) = connection.take_answered() {
            let first_byte = answered.head_sent.saturating_duration_since(arrived);
            let (status, sent) = (answered.status, answered.body_sent);
            context.metrics.request(operation, status, first_byte, sent);
            // The macro formats its fields only for a line it writes.
            if status >= 500 {
                log!(
                    Warn,
                    "answered a client with a server error",
                    request = id,
                    operation = format!("{operation:?}"),
                    status = status
                );
            } else {
                log!(
                    Debug,
                    "answered a client",
                    request = id,
                    operation = format!("{operation:?}"),
                    status = status,
                    bytes = sent,
                    first_byte_ms = format!("{:.3}", first_byte.as_secs_f64() * 1e3)
                );
            }
        }
        if !served? {
            return Ok(());
        }
    }
    Ok(())
}

/// Answers one request, and returns whether the connection can take
/// another.
async fn serve_request(
    connection: &mut Connection,
    head: &RequestHead,
    context: &Context,
) -> io::Result<bool> {
    let len = match head.content_length() {
        Ok(len) => len,
        Err(what) => {
            let response = error(501, "NotImplemented", &format!("unsupported {what}"));
            connection.write_response(&response, false).await?;
            return Ok(false);
        }
    };
    // The signature covers the head, so a request is authenticated and
    // authorized before its body is read. A request answered before its
    // body is read closes the connection.
    let authorized = authenticate(head, context).await.and_then(|client| {
        let head = normalize(head, &context.domains);
        authorize(&head, &client, &context.cache_only).map(|()| (head, client))
    });
    let reusable = match authorized {
        Err(response) => {
            let keep_alive = head.keep_alive && len == 0;
            connection.write_response(&response, keep_alive).await?;
            keep_alive
        }
        Ok((normal, client)) => {
            handle(connection, &normal, &client, len, context).await? && head.keep_alive
        }
    };
    // The client may still be sending a body; draining it lets the client
    // read the answer before the socket closes.
    if !reusable && len > 0 {
        connection.linger().await;
    }
    Ok(reusable)
}

/// The client that signed the request's head, in its `Authorization`
/// header or, for a presigned URL, its query.
async fn authenticate(head: &RequestHead, context: &Context) -> Result<Rc<Credential>, Response> {
    let signed_header = header(&head.headers, "authorization").is_some();
    if !signed_header && !sigv4::is_presigned(&head.query) {
        return Err(auth_error(AuthError::Missing));
    }
    let payload_hash = match header(&head.headers, "x-amz-content-sha256") {
        Some(payload_hash) => payload_hash,
        // A presigned URL signs no body.
        None if !signed_header => sigv4::UNSIGNED_PAYLOAD,
        None => return Err(error(400, "InvalidRequest", "missing x-amz-content-sha256")),
    };
    if payload_hash.starts_with("STREAMING-AWS4-HMAC-SHA256") {
        return Err(error(501, "NotImplemented", "signed streaming uploads"));
    }
    let signable = Signable {
        method: &head.method,
        path: &head.path,
        query: &head.query,
        headers: &head.headers,
        payload_hash,
    };
    // The request's form, time and scope pass before its client is looked
    // up, so one that fails them costs no lookup.
    let signed = sigv4::signed(&signable, sigv4::unix_now()).map_err(auth_error)?;
    let client = match context.clients.find(signed.access_key_id()).await {
        Ok(client) => client,
        Err(Unresolved::Unknown) => return Err(auth_error(AuthError::UnknownAccessKey)),
        Err(Unresolved::Unavailable) => {
            let message = "The metadata service is unavailable. Please try again.";
            return Err(error(503, "ServiceUnavailable", message));
        }
        Err(Unresolved::Busy) => {
            return Err(error(503, "SlowDown", "Please reduce your request rate."));
        }
    };
    signed.check(&*client).map_err(auth_error)?;
    Ok(client)
}

/// The request as the gateway serves it once its signature checks out:
/// path-style, with its bucket first in the path; without a presigned
/// URL's signature, which S3 must not see beside the node's; and with a
/// presigned body's payload hash.
fn normalize<'h>(head: &'h RequestHead, domains: &[String]) -> Cow<'h, RequestHead> {
    let bucket = virtual_bucket(header(&head.headers, "host"), domains);
    let presigned = sigv4::is_presigned(&head.query);
    if bucket.is_none() && !presigned {
        return Cow::Borrowed(head);
    }
    let mut normal = head.clone();
    if let Some(bucket) = bucket {
        normal.path = format!("/{bucket}{}", head.path);
    }
    if presigned {
        let kept: Vec<&str> = head
            .query
            .split('&')
            .filter(|pair| {
                !sigv4::PRESIGN_PARAMETERS.contains(&pair.split('=').next().unwrap_or(""))
            })
            .collect();
        normal.query = kept.join("&");
        if header(&head.headers, "x-amz-content-sha256").is_none() {
            let unsigned = (
                "x-amz-content-sha256".to_string(),
                sigv4::UNSIGNED_PAYLOAD.to_string(),
            );
            normal.headers.push(unsigned);
        }
    }
    Cow::Owned(normal)
}

/// The bucket a virtual-hosted-style request names: what precedes one of
/// the gateway's domains in its `Host`.
fn virtual_bucket(host: Option<&str>, domains: &[String]) -> Option<String> {
    let host = host?.to_ascii_lowercase();
    let name = match host.rsplit_once(':') {
        Some((name, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => name,
        _ => host.as_str(),
    };
    domains.iter().find_map(|domain| {
        let bucket = name.strip_suffix(domain.as_str())?.strip_suffix('.')?;
        (!bucket.is_empty()).then(|| bucket.to_string())
    })
}

/// What a request needs of the client's grants.
enum Need {
    /// Nothing grants it: it is malformed, for the reason given.
    Invalid(&'static str),
    /// Access to its object.
    Object(Access),
    /// Reading the prefix it lists.
    List(String),
    /// Access to part of its bucket: for `DeleteObjects`, whose keys the
    /// grants must each cover, and for requests that reveal only that the
    /// bucket exists.
    Part(Access),
    /// Changing or deleting the bucket.
    Admin,
}

/// Query parameters a listing may carry.
const LISTING: [&str; 17] = [
    "continuation-token",
    "delimiter",
    "encoding-type",
    "fetch-owner",
    "key-marker",
    "list-type",
    "marker",
    "max-keys",
    "max-uploads",
    "optional-object-attributes",
    "prefix",
    "start-after",
    "upload-id-marker",
    "uploads",
    "version-id-marker",
    "versions",
    "x-id",
];

fn need(head: &RequestHead, key: &str) -> Need {
    let reads = head.method == "GET" || head.method == "HEAD";
    if !key.is_empty() {
        return Need::Object(if reads { Access::Read } else { Access::Write });
    }
    let parameters: Vec<(&str, &str)> = head
        .query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
        .collect();
    let names: Vec<&str> = parameters.iter().map(|(name, _)| *name).collect();
    match head.method.as_str() {
        "HEAD" if names.is_empty() => Need::Part(Access::Read),
        "GET" if names == ["location"] => Need::Part(Access::Read),
        // Each parameter once, so the prefix checked is the one S3 lists.
        "GET"
            if names
                .iter()
                .enumerate()
                .any(|(at, name)| names[..at].contains(name)) =>
        {
            Need::Invalid("a listing names a parameter twice")
        }
        "GET" if names.iter().all(|name| LISTING.contains(name)) => {
            let prefix = parameters
                .iter()
                .find(|(name, _)| *name == "prefix")
                .map(|(_, prefix)| percent_decode_str(prefix).decode_utf8_lossy().into_owned());
            Need::List(prefix.unwrap_or_default())
        }
        "POST" if names.contains(&"delete") => Need::Part(Access::Write),
        _ => Need::Admin,
    }
}

/// Whether the client's grants cover what the request does, and a copy's
/// source.
fn authorize(
    head: &RequestHead,
    client: &Credential,
    cache_only: &BTreeSet<String>,
) -> Result<(), Response> {
    let (bucket, key) = split_path(&head.path);
    let allowed = match need(head, &key) {
        Need::Invalid(reason) => return Err(error(400, "InvalidArgument", reason)),
        Need::Object(access) => client.may(access, &bucket, &key),
        Need::List(prefix) => client.may(Access::Read, &bucket, &prefix),
        Need::Part(access) => client.may_reach(access, &bucket),
        Need::Admin => client.may(Access::Admin, &bucket, ""),
    };
    if !allowed {
        return Err(error(403, "AccessDenied", "Access Denied"));
    }
    // A copy reads its source, so the grants must cover the source too.
    if let Some(source) = header(&head.headers, "x-amz-copy-source") {
        let (source_bucket, source_key) = copy_source(source);
        if !client.may(Access::Read, &source_bucket, &source_key) {
            return Err(error(403, "AccessDenied", "Access Denied"));
        }
        if cache_only.contains(&source_bucket) {
            return Err(error(
                501,
                "NotImplemented",
                "cannot copy a cache-only object",
            ));
        }
    }
    Ok(())
}

/// Answers an authorized request with a `len`-byte body, and returns
/// whether the connection can take another request.
async fn handle(
    connection: &mut Connection,
    head: &RequestHead,
    client: &Credential,
    len: u64,
    context: &Context,
) -> io::Result<bool> {
    let payload_hash = header(&head.headers, "x-amz-content-sha256").expect("authenticated");
    let is_digest = payload_hash.len() == 64 && payload_hash.bytes().all(|b| b.is_ascii_hexdigit());
    let digest = is_digest.then(|| payload_hash.to_ascii_lowercase());
    let (bucket, key) = split_path(&head.path);
    let local = !context.cache_only.is_empty() && context.cache_only.contains(&bucket);
    if local && !cache_only::supported(head, &key, len) {
        let response = error(501, "NotImplemented", "unsupported cache-only operation");
        connection
            .write_response(&response, len == 0 && head.keep_alive)
            .await?;
        return Ok(len == 0);
    }
    if local && len == 0 && digest.as_deref().is_some_and(|d| d != sigv4::EMPTY_SHA256) {
        connection
            .write_response(&hash_mismatch(), head.keep_alive)
            .await?;
        return Ok(true);
    }
    let purges = head
        .query
        .split('&')
        .any(|pair| pair.split('=').next() == Some(PURGE));
    if head.method == "POST" && purges && !bucket.is_empty() && !key.is_empty() {
        if len > 0 {
            let response = error(400, "InvalidRequest", "a purge has no body");
            connection.write_response(&response, false).await?;
            return Ok(false);
        }
        let key = ObjectKey { bucket, key };
        return purge(connection, head, key, context).await;
    }
    if !local
        && len == 0
        && let Some(request) = cacheable(head, &bucket, &key)
    {
        if digest
            .as_deref()
            .is_some_and(|digest| digest != sigv4::EMPTY_SHA256)
        {
            let response = hash_mismatch();
            connection
                .write_response(&response, head.keep_alive)
                .await?;
            return Ok(true);
        }
        let Some(overrides) = overrides(&head.query) else {
            let response = error(
                400,
                "InvalidArgument",
                "a response override holds a control character",
            );
            connection
                .write_response(&response, head.keep_alive)
                .await?;
            return Ok(true);
        };
        let presenting = Presenting {
            overrides,
            checksums: header(&head.headers, "x-amz-checksum-mode")
                .is_some_and(|mode| mode.eq_ignore_ascii_case("enabled")),
        };
        return read(connection, request, &presenting, head.keep_alive, context).await;
    }
    let request = Passing {
        head,
        client,
        payload_hash,
        digest,
        len,
        bucket: &bucket,
        key: &key,
        local,
    };
    pass(connection, request, context).await
}

/// The query parameter that makes a `POST` to an object a purge.
const PURGE: &str = "x-accel-purge";

/// Purges an object from the cache: its home, or the next candidate when
/// the home does not answer, drops the object's metadata and blocks and
/// has every other node drop theirs. The client hears once the purge is
/// durable on the node that coordinates it.
async fn purge(
    connection: &mut Connection,
    head: &RequestHead,
    key: ObjectKey,
    context: &Context,
) -> io::Result<bool> {
    let peers = GatewayEngine::peers(&context.gateway);
    for node in GatewayEngine::pass_candidates(&context.gateway, &key) {
        let request = NodeRequest::Purge {
            key: key.clone(),
            passed_on: false,
        };
        match peers
            .exchange_for(node, &request, connection.request_id())
            .await
        {
            Ok(Exchanged {
                answer: NodeAnswer::Written,
                body,
                ..
            }) => {
                peers.idle(body);
                GatewayEngine::written_via(&context.gateway, &key, node);
                GatewayEngine::tell_writes(&context.gateway, vec![(key, Some(node))]).await;
                let response = Response {
                    status: 204,
                    headers: Vec::new(),
                    content_length: 0,
                    body: Bytes::new(),
                };
                connection
                    .write_response(&response, head.keep_alive)
                    .await?;
                return Ok(true);
            }
            Ok(_) => {
                context.metrics.node_failure(NodeFailure::Error);
                log!(
                    Warn,
                    "a node answered a purge out of protocol",
                    request = protocol::logged(connection.request_id()),
                    node = node.0
                )
            }
            Err(failure) => {
                context.metrics.node_failure(NodeFailure::of(&failure));
                log!(
                    Warn,
                    "purging through a node failed",
                    request = protocol::logged(connection.request_id()),
                    node = node.0,
                    error = failure
                )
            }
        }
    }
    let response = error(503, "ServiceUnavailable", "no storage node took the purge");
    connection
        .write_response(&response, head.keep_alive)
        .await?;
    Ok(true)
}

/// The core's request, if the core serves this one.
pub(crate) fn cacheable(head: &RequestHead, bucket: &str, key: &str) -> Option<Request> {
    let method = match head.method.as_str() {
        "GET" => Method::Get,
        "HEAD" => Method::Head,
        _ => return None,
    };
    // The cache serves reads that name only their operation and the
    // response headers they set.
    let served_query = head.query.split('&').all(|pair| {
        let name = pair.split('=').next().unwrap_or("");
        pair.is_empty()
            || name == "x-id"
            || OVERRIDES.iter().any(|(parameter, _)| *parameter == name)
    });
    let unsupported = [
        "if-modified-since",
        "if-unmodified-since",
        "x-amz-server-side-encryption-customer-key",
    ];
    if bucket.is_empty()
        || key.is_empty()
        || !served_query
        || unsupported
            .iter()
            .any(|name| header(&head.headers, name).is_some())
    {
        return None;
    }
    Some(Request {
        method,
        key: ObjectKey {
            bucket: bucket.to_string(),
            key: key.to_string(),
        },
        range: header(&head.headers, "range").and_then(parse_range),
        if_match: etag_condition(header(&head.headers, "if-match"))?,
        if_none_match: etag_condition(header(&head.headers, "if-none-match"))?,
    })
}

/// Serves a read through the gateway: its answer, or a head and then the
/// nodes' bodies, each moved from the node's connection to the client's
/// with `splice`.
async fn read(
    connection: &mut Connection,
    request: Request,
    presenting: &Presenting,
    keep_alive: bool,
    context: &Context,
) -> io::Result<bool> {
    let method = request.method;
    let mut events = GatewayEngine::read(&context.gateway, request, connection.request_id());
    // Body bytes the started response still owes.
    let mut remaining = None;
    // The started response's head, which waits to go out with the body's
    // first bytes.
    let mut waiting: Option<ResponseHead> = None;
    loop {
        // A reset can arrive before any head. An orderly write-half close
        // is legal HTTP and still expects a response.
        let event = tokio::select! {
            biased;
            event = events.recv() => match event { Some(event) => event, None => break },
            ready = connection.stream().ready(tokio::io::Interest::ERROR) => {
                ready?;
                return Err(connection.stream().take_error()?.unwrap_or_else(|| {
                    io::Error::new(io::ErrorKind::ConnectionReset, "client socket closed")
                }));
            }
        };
        match event {
            Event::Respond(head) => {
                let response = answer(&head, method, presenting);
                connection.write_response(&response, true).await?;
                return Ok(true);
            }
            // The core answers a body of no bytes with `Respond`.
            Event::Start(head) => {
                remaining = Some(head.content_length);
                waiting = Some(head);
            }
            Event::Forward {
                from,
                mut body,
                len,
            } => {
                let want = len.min(body.unread());
                // A body within one TLS record comes into memory whole when
                // either link carries kernel TLS, so the event loop sends it
                // with its head, rather than handing it to a worker; a body
                // cut short goes on as far as it came.
                let kernel_tls = connection.kernel_tls() || body.kernel_tls();
                if kernel_tls && want <= zero_copy::INLINE_TLS {
                    let _ = body.hold(want).await;
                }
                // Bytes that came with the node's head go from memory, with
                // the response's head if it still waits, and `splice` moves
                // the rest.
                let held = body.held(want);
                let first = held.len() as u64;
                // Kernel TLS encrypts as it sends: a whole body within one
                // record goes from the event loop, and any longer one from a
                // worker, after the head.
                let whole = first == want && first <= zero_copy::INLINE_TLS;
                let on_workers = connection.kernel_tls() && !whole;
                let (copied, relayed) = match on_workers {
                    true => {
                        let held = Bytes::copy_from_slice(held);
                        body.take_held(held.len());
                        match write_waiting(connection, &mut waiting, presenting, keep_alive).await
                        {
                            Err(error) => (0, Err(Short::Destination(error))),
                            Ok(()) => {
                                let (from, to) = (body.stream(), connection.stream());
                                let left = want - first;
                                let moved = zero_copy::relay_on_workers(held, from, to, left).await;
                                connection.sent_body(moved.0);
                                moved
                            }
                        }
                    }
                    false => {
                        let wrote = match waiting.take() {
                            Some(head) => {
                                let headers =
                                    presenting.present(head.status, client_headers(&head));
                                let framing = Framing::Length(head.content_length);
                                connection
                                    .write_head_and_body(
                                        head.status,
                                        &headers,
                                        framing,
                                        keep_alive,
                                        held,
                                    )
                                    .await
                            }
                            None => connection.write_body(held).await,
                        };
                        body.take_held(first as usize);
                        match (wrote, want - first) {
                            (Err(error), _) => (0, Err(Short::Destination(error))),
                            (Ok(()), 0) => (first, Ok(())),
                            (Ok(()), left) => {
                                let (from, to) = (body.stream(), connection.stream());
                                let kernel_tls = body.kernel_tls();
                                let (spliced, relayed) =
                                    zero_copy::relay(from, to, left, kernel_tls).await;
                                connection.sent_body(spliced);
                                (first + spliced, relayed)
                            }
                        }
                    }
                };
                if let Err(Short::Destination(error)) = relayed {
                    // The client is gone, and needs none of the rest.
                    context.metrics.relay_cut(Side::Client);
                    // Dropping the read cancels the remaining exchanges.
                    return Err(error);
                }
                let read_in_full = relayed.is_ok() && copied == first + body.unread();
                GatewayEngine::forwarded(
                    &context.gateway,
                    from,
                    copied,
                    read_in_full.then_some(body),
                );
                let owed = remaining.unwrap_or(0).saturating_sub(copied);
                remaining = Some(owed);
                if owed == 0 {
                    return Ok(true);
                }
            }
            // The body ends short, and the connection with it.
            Event::Abort => {
                write_waiting(connection, &mut waiting, presenting, keep_alive).await?;
                context.metrics.relay_cut(Side::Node);
                return Ok(false);
            }
        }
    }
    // The gateway dropped the read.
    match remaining {
        None => {
            let response = error(500, "InternalError", "the request was dropped");
            connection.write_response(&response, false).await?;
        }
        Some(_) => write_waiting(connection, &mut waiting, presenting, keep_alive).await?,
    }
    Ok(false)
}

/// Writes the head that waits for its body's first bytes, if one does.
async fn write_waiting(
    connection: &mut Connection,
    waiting: &mut Option<ResponseHead>,
    presenting: &Presenting,
    keep_alive: bool,
) -> io::Result<()> {
    let Some(head) = waiting.take() else {
        return Ok(());
    };
    let headers = presenting.present(head.status, client_headers(&head));
    let framing = Framing::Length(head.content_length);
    connection
        .write_response_head(head.status, &headers, framing, keep_alive)
        .await
}

/// A header borrowed from where the gateway holds it, or made for one
/// response.
type Header<'a> = (Cow<'a, str>, Cow<'a, str>);

/// The headers of a client's response, borrowed from the node's head.
fn client_headers(head: &ResponseHead) -> Vec<Header<'_>> {
    let mut headers = Vec::with_capacity(head.headers.len() + 4);
    headers.push((Cow::from("Accept-Ranges"), Cow::from("bytes")));
    let held = head.headers.iter();
    headers.extend(held.map(|(name, value)| (Cow::from(name.as_str()), Cow::from(value.as_str()))));
    if let Some(etag) = &head.etag {
        headers.push((Cow::from("ETag"), Cow::from(etag.0.as_str())));
    }
    if let Some(range) = head.content_range {
        headers.push((
            Cow::from("Content-Range"),
            Cow::from(format_content_range(range)),
        ));
    }
    if head.status >= 400 {
        headers.push((Cow::from("Content-Type"), Cow::from("application/xml")));
    }
    headers
}

/// A response with no body from the nodes: a HEAD's, or an answer the core
/// gave itself, with an S3 error body for a failure.
fn answer(head: &ResponseHead, method: Method, presenting: &Presenting) -> Response {
    if method == Method::Get && head.status >= 400 {
        return error(head.status, error_code(head), reason_message(head.status));
    }
    let content_length = match method {
        Method::Head => head.content_length,
        Method::Get => 0,
    };
    let headers = presenting
        .present(head.status, client_headers(head))
        .into_iter()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    Response {
        status: head.status,
        headers,
        content_length,
        body: Bytes::new(),
    }
}

/// Cache-only reads travel as one exchange, even for large bodies.
pub(crate) fn local_response(head: &ResponseHead, request: &RequestHead) -> Response {
    let Some(overrides) = overrides(&request.query) else {
        return error(400, "InvalidArgument", "invalid response override");
    };
    let presenting = Presenting {
        overrides,
        checksums: request
            .header("x-amz-checksum-mode")
            .is_some_and(|v| v.eq_ignore_ascii_case("enabled")),
    };
    // HEAD and streamed GETs both carry the selected length. Only a failed
    // GET needs an error body in memory.
    let method = if request.method == "GET" && head.status >= 400 {
        Method::Get
    } else {
        Method::Head
    };
    answer(head, method, &presenting)
}

/// Query parameters that set a header of a read's response, and the
/// header each sets.
const OVERRIDES: [(&str, &str); 6] = [
    ("response-cache-control", "Cache-Control"),
    ("response-content-disposition", "Content-Disposition"),
    ("response-content-encoding", "Content-Encoding"),
    ("response-content-language", "Content-Language"),
    ("response-content-type", "Content-Type"),
    ("response-expires", "Expires"),
];

/// The headers a read's `response-*` parameters set, or `None` if a value
/// holds a control character, which would end the header early.
fn overrides(query: &str) -> Option<Vec<(String, String)>> {
    let mut overrides = Vec::new();
    for pair in query.split('&') {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        let Some((_, header)) = OVERRIDES.iter().find(|(parameter, _)| *parameter == name) else {
            continue;
        };
        let value = percent_decode_str(value).decode_utf8_lossy().into_owned();
        if value.chars().any(char::is_control) {
            return None;
        }
        overrides.push((header.to_string(), value));
    }
    Some(overrides)
}

/// How the gateway presents a read's answer: with the headers its
/// `response-*` parameters set, and with the object's checksums if it
/// asked for them.
struct Presenting {
    overrides: Vec<(String, String)>,
    checksums: bool,
}

impl Presenting {
    /// The headers of an answer with `status`. S3 sends checksums only for
    /// a whole object, and applies overrides only to a success.
    fn present<'a>(&'a self, status: u16, mut headers: Vec<Header<'a>>) -> Vec<Header<'a>> {
        if !(self.checksums && status == 200) {
            headers.retain(|(name, _)| !origin::is_checksum_header(name));
        }
        if (200..300).contains(&status) {
            let overrides = &self.overrides;
            headers.retain(|(name, _)| {
                !overrides
                    .iter()
                    .any(|(set, _)| set.eq_ignore_ascii_case(name))
            });
            let set = overrides.iter();
            headers.extend(
                set.map(|(name, value)| (Cow::from(name.as_str()), Cow::from(value.as_str()))),
            );
        }
        headers
    }
}

/// A request the gateway passes to S3 through a storage node.
struct Passing<'a> {
    head: &'a RequestHead,
    client: &'a Credential,
    payload_hash: &'a str,
    /// The body's SHA-256, when the client signed it.
    digest: Option<String>,
    len: u64,
    bucket: &'a str,
    key: &'a str,
    local: bool,
}

/// Relays a request through a storage node. Cache-only requests stop there.
/// An object's request goes through its home, and a bucket's through a
/// node chosen by the bucket. The body streams to the node as it arrives,
/// except a `DeleteObjects` list, which the gateway reads to learn the keys
/// it deletes.
async fn pass(
    connection: &mut Connection,
    request: Passing<'_>,
    context: &Context,
) -> io::Result<bool> {
    let head = request.head;
    let deletes_objects = head.method == "POST"
        && !request.bucket.is_empty()
        && request.key.is_empty()
        && head
            .query
            .split('&')
            .any(|pair| pair == "delete" || pair.starts_with("delete="));
    if deletes_objects && request.len > MAX_DELETE_BODY {
        let response = error(
            400,
            "EntityTooLarge",
            "the key list is larger than S3 takes",
        );
        connection.write_response(&response, false).await?;
        return Ok(false);
    }
    let expects_continue = header(&head.headers, "expect")
        .is_some_and(|value| value.eq_ignore_ascii_case("100-continue"));
    if request.len > 0 && expects_continue {
        connection.write_continue().await?;
    }
    let listed = match deletes_objects {
        true => {
            let body = connection.read_body(request.len).await?;
            if request
                .digest
                .as_ref()
                .is_some_and(|digest| hex::encode(Sha256::digest(&body)) != *digest)
            {
                connection
                    .write_response(&hash_mismatch(), head.keep_alive)
                    .await?;
                return Ok(true);
            }
            // The grants must cover every key the list deletes.
            let Some(named) = listed_keys(&String::from_utf8_lossy(&body)) else {
                let response = error(
                    400,
                    "MalformedXML",
                    "the key list is not XML the gateway reads",
                );
                connection
                    .write_response(&response, head.keep_alive)
                    .await?;
                return Ok(true);
            };
            if !named
                .iter()
                .all(|key| request.client.may(Access::Write, request.bucket, key))
            {
                let response = error(403, "AccessDenied", "Access Denied");
                connection
                    .write_response(&response, head.keep_alive)
                    .await?;
                return Ok(true);
            }
            Some((body, named))
        }
        false => None,
    };
    let forward = protocol::Forward {
        method: head.method.clone(),
        path: head.path.clone(),
        query: head.query.clone(),
        headers: head
            .headers
            .iter()
            .filter(|(name, _)| !origin::is_hop_header(name))
            .cloned()
            .collect(),
        payload_hash: request.payload_hash.to_string(),
        len: request.len,
    };
    let forward = if request.local {
        NodeRequest::CacheOnly(forward)
    } else {
        NodeRequest::Forward(forward)
    };
    let target = ObjectKey {
        bucket: request.bucket.to_string(),
        key: request.key.to_string(),
    };
    let peers = GatewayEngine::peers(&context.gateway);
    let mut opened = None;
    let candidates = if request.local {
        GatewayEngine::home(&context.gateway, &target)
            .into_iter()
            .collect()
    } else {
        GatewayEngine::pass_candidates(&context.gateway, &target)
    };
    for node in candidates {
        match peers
            .send_head(node, &forward, request.len, connection.request_id())
            .await
        {
            Ok((connection, route)) => {
                opened = Some((node, connection, route));
                break;
            }
            Err(failure) => {
                context.metrics.node_failure(NodeFailure::of(&failure));
                log!(
                    Warn,
                    "passing a request to a node failed",
                    request = protocol::logged(connection.request_id()),
                    node = node.0,
                    error = failure
                )
            }
        }
    }
    let Some((node, mut to_node, route)) = opened else {
        if request.local {
            GatewayEngine::refresh(&context.gateway);
        }
        let response = error(503, "ServiceUnavailable", "no storage node answered");
        connection.write_response(&response, false).await?;
        return Ok(listed.is_some());
    };
    let body_read = match &listed {
        Some((body, _)) => to_node.write_all(body).await.is_ok(),
        None => {
            let stream = to_node.stream();
            let digest = request.digest.as_deref();
            let passing = passthrough::pass_body(connection, request.len, digest, ToNode(stream));
            // The node may answer before the body ends, such as when S3
            // refuses it.
            let answered = async {
                let _ = stream.peek(&mut [0; 1]).await;
            };
            let passed = tokio::select! {
                biased;
                passed = passing => Some(passed),
                () = answered => None,
            };
            match passed {
                Some(Ok(true)) => true,
                Some(Ok(false)) => {
                    // Closing the node's connection ends the body short,
                    // so S3 never takes it.
                    connection
                        .write_response(&hash_mismatch(), head.keep_alive)
                        .await?;
                    return Ok(true);
                }
                Some(Err(Short::Source(failure))) => return Err(failure),
                Some(Err(Short::Destination(_))) | None => false,
            }
        }
    };
    let answered = match to_node.read_response_head().await {
        Ok((status, headers)) => protocol::decode_answer(status, &headers)
            .map(|answer| (answer, headers))
            .map_err(io::Error::other),
        Err(failure) => Err(failure),
    };
    let (status, headers, length, node_closes) = match answered {
        Ok((
            NodeAnswer::Forwarded {
                status,
                headers,
                length,
            },
            hop,
        )) => {
            if let Some(versions) = protocol::versions(&hop) {
                GatewayEngine::versions(&context.gateway, node, versions);
            }
            let closes = header(&hop, "connection").is_some_and(|value| value == "close");
            (status, headers, length, closes)
        }
        Ok(_) | Err(_) => {
            match answered {
                Err(failure) => {
                    context.metrics.node_failure(NodeFailure::of(&failure));
                    log!(
                        Warn,
                        "passing a request through a node failed",
                        request = protocol::logged(connection.request_id()),
                        node = node.0,
                        error = failure
                    );
                }
                Ok(_) => context.metrics.node_failure(NodeFailure::Error),
            }
            let response = error(502, "BadGateway", "the storage node failed");
            connection.write_response(&response, false).await?;
            return Ok(false);
        }
    };
    if status < 300 && !request.local {
        match listed {
            Some((_, named)) => {
                let keys = named
                    .into_iter()
                    .map(|key| ObjectKey {
                        bucket: request.bucket.to_string(),
                        key,
                    })
                    .collect();
                let applied = GatewayEngine::written(&context.gateway, keys).await;
                GatewayEngine::tell_writes(&context.gateway, applied).await;
            }
            None => {
                if let Some(key) = passthrough::written_key(&head.method, &head.path) {
                    GatewayEngine::written_via(&context.gateway, &key, node);
                    GatewayEngine::tell_writes(&context.gateway, vec![(key, Some(node))]).await;
                }
            }
        }
    }
    let bodiless = passthrough::bodiless(&head.method, status);
    let framing = match (bodiless, length) {
        (true, length) => Framing::Length(length.unwrap_or(0)),
        (false, Some(length)) => Framing::Length(length),
        (false, None) => Framing::Chunked,
    };
    let keep_alive = head.keep_alive && body_read;
    connection
        .write_response_head(status, &headers, framing, keep_alive)
        .await?;
    let complete = match (bodiless, framing) {
        (true, _) => true,
        (false, Framing::Length(length)) => {
            let kernel_tls = to_node.kernel_tls() || connection.kernel_tls();
            let (copied, relayed) =
                zero_copy::relay(to_node.stream(), connection.stream(), length, kernel_tls).await;
            connection.sent_body(copied);
            if let Err(Short::Destination(failure)) = relayed {
                context.metrics.relay_cut(Side::Client);
                return Err(failure);
            }
            copied == length
        }
        (false, Framing::Chunked) => match relay_chunks(&mut to_node, connection).await {
            Ok(complete) => complete,
            Err(failure) => {
                context.metrics.relay_cut(Side::Client);
                return Err(failure);
            }
        },
    };
    if !complete {
        context.metrics.relay_cut(Side::Node);
    }
    if complete && body_read && !node_closes {
        peers.keep(node, to_node, &route);
    }
    Ok(complete && body_read)
}

/// Relays a chunked body from a node to the client, and returns whether it
/// arrived in full.
async fn relay_chunks(from: &mut Connection, to: &mut Connection) -> io::Result<bool> {
    let mut left = 0;
    loop {
        match from.read_chunked(&mut left).await {
            Ok(Some(piece)) => to.write_chunk(&piece).await?,
            Ok(None) => break,
            // The body ends short, and the connection with it.
            Err(_) => return Ok(false),
        }
    }
    to.finish_chunks().await?;
    Ok(true)
}

fn hash_mismatch() -> Response {
    error(
        400,
        "XAmzContentSHA256Mismatch",
        "the body does not match its hash",
    )
}

/// The `<Key>` elements of a `DeleteObjects` request body.
///
/// Every element named `Key`, in any namespace and however its tag is
/// written, counts, with CDATA and character references in its text: the
/// keys S3 reads. `None` for a body that isn't XML, or that holds a DTD,
/// whose entities could name keys the gateway never sees.
fn listed_keys(xml: &str) -> Option<Vec<String>> {
    use xmlparser::{ElementEnd, Token, Tokenizer};
    let mut keys = Vec::new();
    // Whether each open element is a `Key`, and the text of the one read.
    let mut open: Vec<bool> = Vec::new();
    let mut key: Option<String> = None;
    for token in Tokenizer::from(xml) {
        match token.ok()? {
            Token::ElementStart { local, .. } => {
                // A key holds only text.
                if key.is_some() {
                    return None;
                }
                open.push(local.as_str() == "Key");
            }
            Token::ElementEnd { end, .. } => match end {
                ElementEnd::Open => {
                    if open.last() == Some(&true) {
                        key = Some(String::new());
                    }
                }
                ElementEnd::Empty => {
                    if open.pop()? {
                        keys.push(String::new());
                    }
                }
                ElementEnd::Close(_, local) => {
                    if open.pop()? != (local.as_str() == "Key") {
                        return None;
                    }
                    if let Some(read) = key.take() {
                        keys.push(read);
                    }
                }
            },
            Token::Text { text } => {
                if let Some(key) = key.as_mut() {
                    key.push_str(&unescape(text.as_str())?);
                }
            }
            Token::Cdata { text, .. } => {
                if let Some(key) = key.as_mut() {
                    key.push_str(text.as_str());
                }
            }
            Token::DtdStart { .. }
            | Token::EmptyDtd { .. }
            | Token::EntityDeclaration { .. }
            | Token::DtdEnd { .. } => return None,
            _ => {}
        }
    }
    open.is_empty().then_some(keys)
}

/// `text` with XML's predefined entities and character references
/// replaced; `None` if it names any other entity.
fn unescape(text: &str) -> Option<String> {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let end = rest[at..].find(';')? + at;
        let name = &rest[at + 1..end];
        let decoded = match name {
            "lt" => '<',
            "gt" => '>',
            "amp" => '&',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let code = match name.strip_prefix("#x").or_else(|| name.strip_prefix("#X")) {
                    Some(hex) => u32::from_str_radix(hex, 16).ok()?,
                    None => name.strip_prefix('#')?.parse().ok()?,
                };
                char::from_u32(code)?
            }
        };
        out.push(decoded);
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    Some(out)
}

/// The bucket and key an `x-amz-copy-source` names.
fn copy_source(value: &str) -> (String, String) {
    let value = value.split_once('?').map_or(value, |(source, _)| source);
    split_path(&format!("/{}", value.trim_start_matches('/')))
}

fn auth_error(failure: AuthError) -> Response {
    let code = match failure {
        AuthError::Missing => "AccessDenied",
        AuthError::Malformed(_) => "AuthorizationHeaderMalformed",
        AuthError::UnknownAccessKey => "InvalidAccessKeyId",
        AuthError::Expired => "RequestTimeTooSkewed",
        AuthError::SignatureMismatch => "SignatureDoesNotMatch",
        AuthError::UnsignedHeader(_) => "AccessDenied",
    };
    error(403, code, &failure.to_string())
}

/// An S3 error code for a status the core answered without S3's own
/// error body.
fn error_code(head: &ResponseHead) -> &'static str {
    match head.status {
        400 => "InvalidRequest",
        403 => "AccessDenied",
        404 => "NoSuchKey",
        412 => "PreconditionFailed",
        416 => "InvalidRange",
        501 => "NotImplemented",
        503 => "ServiceUnavailable",
        _ => "InternalError",
    }
}

fn reason_message(status: u16) -> &'static str {
    match status {
        400 => "The request is invalid.",
        403 => "Access Denied",
        404 => "The specified key does not exist.",
        412 => "At least one of the pre-conditions you specified did not hold",
        416 => "The requested range is not satisfiable",
        501 => "A header you provided implies functionality that is not implemented.",
        503 => "Please reduce your request rate.",
        _ => "We encountered an internal error. Please try again.",
    }
}

pub(crate) fn error(status: u16, code: &str, message: &str) -> Response {
    let body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>{message}</Message></Error>"
    );
    Response {
        status,
        headers: vec![("Content-Type".to_string(), "application/xml".to_string())],
        content_length: body.len() as u64,
        body: Bytes::from(body),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_path_style_requests() {
        assert_eq!(split_path("/"), (String::new(), String::new()));
        assert_eq!(split_path("/bucket"), ("bucket".into(), String::new()));
        assert_eq!(
            split_path("/bucket/a/b%20c"),
            ("bucket".into(), "a/b c".into())
        );
    }

    #[test]
    fn reads_copy_sources() {
        assert_eq!(
            copy_source("logs/a%20b?versionId=3"),
            ("logs".into(), "a b".into())
        );
        assert_eq!(copy_source("/logs/x/y"), ("logs".into(), "x/y".into()));
    }

    #[test]
    fn lists_deleted_keys() {
        let xml =
            "<Delete><Object><Key>a&amp;b</Key></Object><Object><Key>c/d</Key></Object></Delete>";
        assert_eq!(listed_keys(xml), Some(vec!["a&b".into(), "c/d".into()]));
    }

    /// However a key is written, the gateway reads the key S3 would.
    #[test]
    fn lists_keys_however_they_are_written() {
        let keys = |xml: &str| listed_keys(xml).map(|keys| keys.join(","));
        let written = [
            "<Delete><Object><Key >s/1</Key ></Object></Delete>",
            r#"<Delete><Object><Key xmlns="">s/1</Key></Object></Delete>"#,
            r#"<d:Delete xmlns:d="x"><d:Object><d:Key>s/1</d:Key></d:Object></d:Delete>"#,
            "<Delete><Object><Key><![CDATA[s/1]]></Key></Object></Delete>",
            "<Delete><Object><Key>s<!-- -->/&#x31;</Key></Object></Delete>",
        ];
        for xml in written {
            assert_eq!(keys(xml), Some("s/1".into()), "{xml}");
        }
        let refused = [
            r#"<!DOCTYPE d [<!ENTITY e "s/1">]><Delete><Object><Key>&e;</Key></Object></Delete>"#,
            "<Delete><Object><Key>s/1</Object></Delete>",
            "<Delete><Object><Key><Key>s/1</Key></Key></Object></Delete>",
        ];
        for xml in refused {
            assert_eq!(keys(xml), None, "{xml}");
        }
    }
}
