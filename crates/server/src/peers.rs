//! The client side of the cluster protocol, which gateways and storage
//! nodes both speak to storage nodes: connections kept idle between
//! requests, and answers whose bodies stay in their connections until read.

use crate::config::TcpConfig;
use crate::http::{Connection, header};
use crate::protocol::{self, NodeAnswer, NodeRequest, RequestId, Versions};
use crate::tls::Connector;
use bytes::Bytes;
use rustix::io::Errno;
use rustix::net::RecvFlags;
use s3_accelerator_core::membership::Route;
use s3_accelerator_core::placement::{NodeId, Ring};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::rc::Rc;
use std::time::Duration;
use tokio::io::Interest;
use tokio::net::{TcpSocket, TcpStream};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Linux 6.15's socket options for those timers, which the libc crate
/// lacks.
const TCP_RTO_MIN_US: libc::c_int = 45;
const TCP_DELACK_MAX_US: libc::c_int = 46;

/// Sets the cluster's TCP timers on a socket for links between gateways and
/// nodes, or between nodes, before its handshake: the handshake's round
/// trip starts the timeout's estimate, which falls only slowly to a floor
/// set later. A kernel that refuses them keeps its defaults, which only
/// recover from losses more slowly.
pub fn cluster_timers(socket: &impl AsRawFd, tcp: TcpConfig) {
    let fd = socket.as_raw_fd();
    for (option, value) in [
        (TCP_RTO_MIN_US, tcp.rto_min_us),
        (TCP_DELACK_MAX_US, tcp.delack_max_us),
    ] {
        let Ok(value) = libc::c_int::try_from(value) else {
            continue;
        };
        if value == 0 {
            continue;
        }
        // SAFETY: `fd` is open for the call, and the option's value is the
        // `c_int` whose size it passes.
        let _ = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_TCP,
                option,
                (&raw const value).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
    }
}

pub struct Peers {
    /// Where each node listens, as the config and rings tell, and the
    /// secret the cluster shares.
    addresses: RefCell<BTreeMap<NodeId, Route>>,
    revision: Cell<Option<(u64, u64)>>,
    secret: Rc<str>,
    /// Nodes take members over mutual TLS when set.
    tls: Option<Connector>,
    tcp: TcpConfig,
    idle: RefCell<BTreeMap<NodeId, Vec<Connection>>>,
}

/// A node's answer whose body is still in its connection: its first bytes
/// read with the head, and the rest in the socket.
pub struct NodeBody {
    route: Route,
    node: NodeId,
    connection: Connection,
    /// Body bytes still unread, those read with the head among them.
    len: u64,
}

impl NodeBody {
    pub fn stream(&self) -> &TcpStream {
        self.connection.stream()
    }

    /// Whether the kernel holds the connection's TLS session.
    pub fn kernel_tls(&self) -> bool {
        self.connection.kernel_tls()
    }

    /// Body bytes still unread.
    pub fn unread(&self) -> u64 {
        self.len
    }

    /// The first of the body's next `most` bytes that arrived with its
    /// head, which go on from memory; the rest are in the socket.
    pub fn held(&self, most: u64) -> &[u8] {
        let held = self.connection.buffered();
        &held[..held.len().min(usize::try_from(most).unwrap_or(usize::MAX))]
    }

    /// Reads the body's next `most` bytes into memory, so they go on with
    /// the bytes that came with the head.
    pub async fn hold(&mut self, most: u64) -> io::Result<()> {
        let len = usize::try_from(most.min(self.len)).unwrap_or(usize::MAX);
        self.connection.fill_buffer(len).await
    }

    /// Marks the first `len` held bytes sent on.
    pub fn take_held(&mut self, len: usize) {
        self.connection.consume_buffered(len);
        self.len = self.len.saturating_sub(len as u64);
    }

    /// Marks `copied` more bytes of the body read.
    pub fn consumed(&mut self, copied: u64) {
        self.len = self.len.saturating_sub(copied);
    }
}

/// A node's answer, the versions it stamped it with, and its body.
pub struct Exchanged {
    pub answer: NodeAnswer,
    pub versions: Option<Versions>,
    pub body: NodeBody,
}

impl Peers {
    pub fn new(
        addresses: BTreeMap<NodeId, String>,
        secret: Rc<str>,
        tls: Option<Connector>,
        tcp: TcpConfig,
    ) -> Rc<Peers> {
        Rc::new(Peers {
            addresses: RefCell::new(
                addresses
                    .into_iter()
                    .map(|(id, address)| (id, Route { address, run: 0 }))
                    .collect(),
            ),
            revision: Cell::new(None),
            secret,
            tls,
            tcp,
            idle: RefCell::new(BTreeMap::new()),
        })
    }

    /// Learns where nodes are reached, such as nodes that joined after the
    /// config was written.
    pub fn learn(&self, addresses: &BTreeMap<NodeId, Route>) {
        let mut known = self.addresses.borrow_mut();
        for (&id, route) in addresses {
            if known
                .get(&id)
                .is_some_and(|old| old == route || (old.run > 0 && old.run >= route.run))
            {
                continue;
            }
            // Confirming a configured endpoint for the first time leaves
            // the socket that brought us the ring usable.
            if let Some(previous) = known.insert(id, route.clone())
                && !Self::same_endpoint(&previous, route)
            {
                self.idle.borrow_mut().remove(&id);
            }
            self.revision.set(None);
        }
    }

    fn same_endpoint(opened: &Route, current: &Route) -> bool {
        opened.address == current.address && (opened.run == 0 || opened.run == current.run)
    }

    pub fn routes(&self) -> BTreeMap<NodeId, Route> {
        self.addresses.borrow().clone()
    }

    /// Calculated only after a ring or endpoint changes. Exclude members
    /// kept just for fallback, which gateways cannot see in a ring reply.
    pub fn revision(&self, ring: &Ring) -> u64 {
        if let Some((version, stamp)) = self.revision.get()
            && version == ring.version()
        {
            return stamp;
        }
        let known = self.addresses.borrow();
        let mut bytes = Vec::new();
        for member in ring.members() {
            if let Some(route) = known.get(&member.id) {
                bytes.extend_from_slice(&member.id.0.to_le_bytes());
                bytes.extend_from_slice(&route.run.to_le_bytes());
                bytes.extend_from_slice(route.address.as_bytes());
                bytes.push(0);
            }
        }
        let stamp = xxhash_rust::xxh3::xxh3_64(&bytes);
        self.revision.set(Some((ring.version(), stamp)));
        stamp
    }

    fn route(&self, node: NodeId) -> io::Result<Route> {
        self.addresses
            .borrow()
            .get(&node)
            .cloned()
            .ok_or_else(|| io::Error::other(format!("no address for node {}", node.0)))
    }

    /// Every node whose address this process knows.
    pub fn nodes(&self) -> Vec<NodeId> {
        self.addresses.borrow().keys().copied().collect()
    }

    /// Sends one request to `node` and reads the answer's head, leaving its
    /// body in the connection. An idle connection the node has since closed
    /// gets one retry on a new one.
    pub async fn exchange(&self, node: NodeId, request: &NodeRequest) -> io::Result<Exchanged> {
        self.exchange_for(node, request, None).await
    }

    /// As `exchange`, for the client request `id`.
    pub async fn exchange_for(
        &self,
        node: NodeId,
        request: &NodeRequest,
        id: Option<RequestId>,
    ) -> io::Result<Exchanged> {
        let route = self.route(node)?;
        let address = route.address.as_str();
        let secret = &self.secret;
        let (answer, versions, len, connection) = match self.take_idle(node) {
            Some(connection) => match exchange_on(connection, request, secret, id).await {
                Ok(exchanged) => exchanged,
                Err(_) => exchange_on(self.connect(address).await?, request, secret, id).await?,
            },
            None => exchange_on(self.connect(address).await?, request, secret, id).await?,
        };
        let body = NodeBody {
            route,
            node,
            connection,
            len,
        };
        Ok(Exchanged {
            answer,
            versions,
            body,
        })
    }

    /// Sends the head of `request`, for the client request `id`, to `node`,
    /// and returns the connection, which takes the request's `len`-byte body
    /// next.
    pub async fn send_head(
        &self,
        node: NodeId,
        request: &NodeRequest,
        len: u64,
        id: Option<RequestId>,
    ) -> io::Result<(Connection, Route)> {
        let route = self.route(node)?;
        let mut connection = match self.take_idle(node) {
            Some(connection) => connection,
            None => self.connect(&route.address).await?,
        };
        let head = protocol::request_head(request, &self.secret, id, len);
        connection.write_all(head.as_bytes()).await?;
        Ok((connection, route))
    }

    /// A new connection to the node at `address`, with its handshake done.
    async fn connect(&self, address: &str) -> io::Result<Connection> {
        let connecting = async {
            let stream = connect_tuned(address, self.tcp).await?;
            stream.set_nodelay(true)?;
            match &self.tls {
                Some(tls) => Ok(Connection::tls(tls.connect(stream, address).await?)),
                None => Ok(Connection::new(stream)),
            }
        };
        tokio::time::timeout(CONNECT_TIMEOUT, connecting)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }

    /// Keeps a connection whose last answer was read in full for the next
    /// request.
    pub fn keep(&self, node: NodeId, connection: Connection, opened: &Route) {
        if !self
            .addresses
            .borrow()
            .get(&node)
            .is_some_and(|current| Self::same_endpoint(opened, current))
        {
            return;
        }
        settle(&connection);
        self.idle
            .borrow_mut()
            .entry(node)
            .or_default()
            .push(connection);
    }

    /// An idle connection to `node` the node has kept open.
    fn take_idle(&self, node: NodeId) -> Option<Connection> {
        let mut idle = self.idle.borrow_mut();
        let connections = idle.get_mut(&node)?;
        std::iter::from_fn(|| connections.pop()).find(open)
    }

    /// Keeps a connection for the next request if its last answer was read
    /// in full, and nothing past it, and otherwise closes it.
    pub fn idle(&self, body: NodeBody) {
        if body.len == 0 && body.connection.buffered().is_empty() {
            self.keep(body.node, body.connection, &body.route);
        }
    }

    /// Reads a body whole, such as a previous owner's blocks, and keeps its
    /// connection.
    pub async fn read_body(&self, mut body: NodeBody) -> io::Result<Bytes> {
        let len = body.len;
        let bytes = body.connection.read_body(len).await?;
        body.len = 0;
        self.idle(body);
        Ok(bytes.into())
    }
}

/// Connects to the first of `address`'s addresses that answers, with the
/// cluster's TCP timers set before the handshake.
async fn connect_tuned(address: &str, tcp: TcpConfig) -> io::Result<TcpStream> {
    let mut failure = io::Error::new(io::ErrorKind::InvalidInput, "no address to connect to");
    for address in tokio::net::lookup_host(address).await? {
        let socket = match address {
            SocketAddr::V4(_) => TcpSocket::new_v4()?,
            SocketAddr::V6(_) => TcpSocket::new_v6()?,
        };
        cluster_timers(&socket, tcp);
        match socket.connect(address).await {
            Ok(stream) => return Ok(stream),
            Err(error) => failure = error,
        }
    }
    Err(failure)
}

/// Whether an idle connection is still open, with nothing unread: a node
/// that restarted closed it, and a stray byte would corrupt the next
/// answer.
fn open(connection: &Connection) -> bool {
    let mut byte = [0; 1];
    let flags = RecvFlags::PEEK | RecvFlags::DONTWAIT;
    matches!(
        rustix::net::recv(connection.stream(), &mut byte, flags),
        Err(Errno::AGAIN)
    )
}

/// Forgets that `connection` turned readable: its last answer was read in
/// full, so the next request waits for the node's answer rather than first
/// trying a read that finds nothing. Costs no syscall.
fn settle(connection: &Connection) {
    let nothing = || Err::<(), _>(io::Error::from(io::ErrorKind::WouldBlock));
    let _ = connection.stream().try_io(Interest::READABLE, nothing);
}

async fn exchange_on(
    mut connection: Connection,
    request: &NodeRequest,
    secret: &str,
    id: Option<RequestId>,
) -> io::Result<(NodeAnswer, Option<Versions>, u64, Connection)> {
    let head = protocol::request_head(request, secret, id, 0);
    connection.write_all(head.as_bytes()).await?;
    // The answer's first body bytes come with its head. Over kernel TLS,
    // reading the head decrypts its record on the event loop either way,
    // and a worker's `splice` decrypts the rest.
    let (status, headers) = connection.read_answer_head().await?;
    let answer = protocol::decode_answer(status, &headers).map_err(io::Error::other)?;
    let versions = protocol::versions(&headers);
    let len = header(&headers, "content-length")
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0);
    Ok((answer, versions, len, connection))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn old_endpoints_cannot_reenter_the_pool() {
        let peers = Peers::new(BTreeMap::new(), "s".into(), None, Default::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let node = NodeId(1);
        let old = Route {
            address: address.to_string(),
            run: 1,
        };
        let new = Route {
            address: "127.0.0.1:1".into(),
            run: 2,
        };
        let learn = |route| peers.learn(&[(node, route)].into());
        learn(old.clone());
        let connect = || async { Connection::new(TcpStream::connect(address).await.unwrap()) };
        peers.keep(node, connect().await, &old);
        let busy = connect().await;
        assert_eq!(peers.idle.borrow()[&node].len(), 1);
        learn(new.clone());
        assert!(!peers.idle.borrow().contains_key(&node));
        peers.keep(node, busy, &old);
        assert!(!peers.idle.borrow().contains_key(&node));
        learn(old);
        learn(Route {
            address: "old-config".into(),
            run: 0,
        });
        assert_eq!(peers.route(node).unwrap(), new);
    }
}
