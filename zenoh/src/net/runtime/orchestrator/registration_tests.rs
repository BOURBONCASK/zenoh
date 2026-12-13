//
// Copyright (c) 2026 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! The registration of a dialled endpoint against the close of the transport it was dialled
//! for.
//!
//! A connector that opens a transport registers the endpoint it dialled in the session of the
//! transport, in two steps: [`Runtime::insert_dialled_endpoint`], then
//! [`Runtime::confirm_dialled_endpoint`]. The close of the transport has two steps too: the
//! transport stops handing out its callback, then its `closed_session` takes the registered
//! endpoints and dials them again. Each test runs one interleaving of these steps on real
//! transports, stopping a close between its two steps with the deletion gate of the transport
//! tests where needed, and checks that the reconnection has exactly one owner:
//!
//! + exactly one of the registration and the close hands the reconnection to a connector;
//! + the dialler gets one transport back, over one link, and no connector keeps dialling;
//! + the endpoint is registered in the new session, which dials it again at the next close.
//!
//! Every connection goes through a forwarder that counts them: a connector that keeps dialling
//! while the transport is up shows as more connections.

use std::{
    io,
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use zenoh_core::ztimeout;
use zenoh_protocol::core::{EndPoint, ZenohIdProto};
use zenoh_transport::unicast::{test_helpers::gate_deletions, TransportUnicast};

use super::*;
use crate::{net::runtime::RuntimeBuilder, Config};

const TIMEOUT: Duration = Duration::from_secs(10);
const SLEEP: Duration = Duration::from_millis(10);
/// Several times the longest retry period of the dialler: a connector that keeps dialling
/// shows within it.
const QUIET: Duration = Duration::from_millis(1500);
const RETRY: &str = r#"{ period_init_ms: 100, period_max_ms: 400, period_increase_factor: 2 }"#;

/// Where the close of the transport falls in the registration of its endpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Close {
    /// Before the insert. The close has ended: its `closed_session` found no endpoint.
    BeforeInsert,
    /// Before the insert. The close stops between its two steps until the registration ends.
    BeforeInsertHeld,
    /// Between the insert and the confirmation. The close has ended: its `closed_session` took
    /// the endpoint.
    BetweenSteps,
    /// Between the insert and the confirmation. The close stops between its two steps until the
    /// registration ends.
    BetweenStepsHeld,
    /// After the registration.
    AfterConfirmation,
}

impl Close {
    /// Whether the connector keeps the reconnection (the registration fails), rather than the
    /// session of the closed transport.
    fn connector_owns(self) -> bool {
        matches!(
            self,
            Close::BeforeInsert | Close::BeforeInsertHeld | Close::BetweenStepsHeld
        )
    }
}

/// The node that dials, and the link it dials.
#[derive(Clone, Copy, Debug)]
enum Dialler {
    /// A router, over TCP.
    Router,
    /// A leaf router (`gateway.north.mode: "client"`), over its uplink, a unix socket.
    #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
    LeafNorth,
    /// The same leaf router, over its TCP link to another router, which is not an uplink.
    #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
    LeafInner,
    /// A client with two configured endpoints, one router behind each, over TCP.
    Client,
}

/// A stream that a forwarder can copy in both directions.
trait Duplex: io::Read + io::Write + Send + Sized + 'static {
    fn duplicate(&self) -> Self;
    fn close_write(&self);
}

impl Duplex for TcpStream {
    fn duplicate(&self) -> Self {
        self.try_clone().unwrap()
    }
    fn close_write(&self) {
        let _ = self.shutdown(Shutdown::Write);
    }
}

#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
impl Duplex for std::os::unix::net::UnixStream {
    fn duplicate(&self) -> Self {
        self.try_clone().unwrap()
    }
    fn close_write(&self) {
        let _ = self.shutdown(Shutdown::Write);
    }
}

/// Copies a connection in both directions; it is open until both copies end.
fn splice<S: Duplex>(client: S, server: S, open: Arc<Open>) {
    let (client_out, server_out) = (client.duplicate(), server.duplicate());
    let open_out = open.clone();
    std::thread::spawn(move || {
        let (mut from, mut to) = (client, server_out);
        let _ = io::copy(&mut from, &mut to);
        to.close_write();
        drop(open_out);
    });
    std::thread::spawn(move || {
        let (mut from, mut to) = (server, client_out);
        let _ = io::copy(&mut from, &mut to);
        to.close_write();
        drop(open);
    });
}

/// The connections of a forwarder that are open, and the pairs of them that were open at the
/// same time, by index (the count of connections when each was made).
#[derive(Default)]
struct Openings {
    open: Mutex<Vec<usize>>,
    overlaps: Mutex<Vec<(usize, usize)>>,
}

/// A connection of a forwarder, open until dropped.
struct Open {
    openings: Arc<Openings>,
    index: usize,
}

impl Open {
    fn new(openings: &Arc<Openings>, index: usize) -> Arc<Self> {
        let mut open = openings.open.lock().unwrap();
        openings
            .overlaps
            .lock()
            .unwrap()
            .extend(open.iter().map(|earlier| (*earlier, index)));
        open.push(index);
        Arc::new(Open {
            openings: openings.clone(),
            index,
        })
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        let index = self.index;
        self.openings.open.lock().unwrap().retain(|i| *i != index);
    }
}

/// Forwards the connections made to its endpoint to a listener, and counts them. While it is
/// held, it closes each connection at once, which fails the open of its dialler.
struct Forwarder {
    endpoint: EndPoint,
    connections: Arc<AtomicUsize>,
    openings: Arc<Openings>,
    #[cfg_attr(not(feature = "transport_multilink"), allow(dead_code))]
    held: Arc<AtomicBool>,
}

impl Forwarder {
    fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }

    /// The pairs of connections made since `mark` (a count of connections) that were open at the
    /// same time.
    fn overlaps_since(&self, mark: usize) -> Vec<(usize, usize)> {
        let overlaps = self.openings.overlaps.lock().unwrap();
        overlaps
            .iter()
            .filter(|(a, _)| *a >= mark)
            .copied()
            .collect()
    }
}

fn forward<S: Duplex>(
    endpoint: String,
    mut accept: impl FnMut() -> io::Result<S> + Send + 'static,
    connect: impl Fn() -> io::Result<S> + Send + 'static,
) -> Forwarder {
    let connections = Arc::new(AtomicUsize::new(0));
    let openings = Arc::new(Openings::default());
    let held = Arc::new(AtomicBool::new(false));
    let (counted, opened, holding) = (connections.clone(), openings.clone(), held.clone());
    std::thread::spawn(move || loop {
        let Ok(client) = accept() else { return };
        let open = Open::new(&opened, counted.fetch_add(1, Ordering::SeqCst));
        if holding.load(Ordering::SeqCst) {
            continue;
        }
        if let Ok(server) = connect() {
            splice(client, server, open);
        }
    });
    Forwarder {
        endpoint: endpoint.parse().unwrap(),
        connections,
        openings,
        held,
    }
}

/// A forwarder to the TCP listener at `target` (`address:port`).
fn tcp_forwarder(target: String) -> Forwarder {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("tcp/{}", listener.local_addr().unwrap());
    forward(
        endpoint,
        move || listener.accept().map(|(s, _)| s),
        move || TcpStream::connect(&target),
    )
}

#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
fn unix_socket(name: &str) -> String {
    let path = std::env::temp_dir().join(format!("zreg-{}-{name}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path.display().to_string()
}

/// A forwarder to the unix socket listener at `target` (a path).
#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
fn unix_forwarder(name: &str, target: String) -> Forwarder {
    use std::os::unix::net::{UnixListener, UnixStream};
    let path = unix_socket(name);
    let listener = UnixListener::bind(&path).unwrap();
    forward(
        format!("unixsock-stream/{path}"),
        move || listener.accept().map(|(s, _)| s),
        move || UnixStream::connect(&target),
    )
}

fn config(mode: &str, zid: &str) -> Config {
    let mut c = Config::default();
    c.insert_json5("mode", &format!(r#""{mode}""#)).unwrap();
    c.insert_json5("id", &format!(r#""{zid}""#)).unwrap();
    c.insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    c.insert_json5("listen/endpoints", "[]").unwrap();
    c.insert_json5("connect/retry", RETRY).unwrap();
    c
}

/// A router that listens on `endpoint`, and the address or path that its listener got.
async fn remote(zid: &str, gateway: Option<&str>, endpoint: &str) -> (Runtime, String) {
    let mut c = config("router", zid);
    if let Some(gateway) = gateway {
        c.insert_json5("gateway", gateway).unwrap();
    }
    let runtime = ztimeout!(RuntimeBuilder::new(c).build()).unwrap();
    let locator = ztimeout!(runtime.manager().add_listener(endpoint.parse().unwrap())).unwrap();
    (runtime, locator.address().to_string())
}

/// The dialler, the endpoint under test, the forwarders of all its endpoints, and the routers
/// behind them.
struct Nodes {
    dialler: Runtime,
    endpoint: EndPoint,
    forwarders: Vec<Forwarder>,
    remotes: Vec<ZenohIdProto>,
    _keep: Vec<Runtime>,
}

impl Nodes {
    async fn new(dialler: Dialler, prefix: &str) -> Self {
        let zid = |n: u8| format!("{prefix}{n:02x}");
        let (mode, mut gateway, remotes): (&str, Option<String>, Vec<(Runtime, String)>) =
            match dialler {
                Dialler::Router => (
                    "router",
                    None,
                    vec![remote(&zid(1), None, "tcp/127.0.0.1:0").await],
                ),
                #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
                Dialler::LeafNorth | Dialler::LeafInner => (
                    "router",
                    Some(format!(
                        r#"{{
                        north: {{
                            mode: "client",
                            uplinks: [{{ link_protocols: ["unixsock-stream"] }}],
                            interests: [
                                {{ key_expr: "r1/**", subscribers: true, queryables: true, tokens: true }},
                            ],
                        }},
                        south: [
                            {{ filters: [{{ modes: ["router"], zids: ["{inner}"] }}] }},
                            {{ filters: [{{ modes: ["client"] }}] }},
                        ],
                    }}"#,
                        inner = zid(3)
                    )),
                    vec![
                        remote(
                            &zid(1),
                            Some(r#"{ south: [{ filters: [{ modes: ["client", "peer"] }] }] }"#),
                            &format!(
                                "unixsock-stream/{}",
                                unix_socket(&format!("{prefix}-cloud"))
                            ),
                        )
                        .await,
                        remote(&zid(3), None, "tcp/127.0.0.1:0").await,
                    ],
                ),
                Dialler::Client => (
                    "client",
                    None,
                    vec![
                        remote(&zid(1), None, "tcp/127.0.0.1:0").await,
                        remote(&zid(3), None, "tcp/127.0.0.1:0").await,
                    ],
                ),
            };
        let forwarders: Vec<Forwarder> = match dialler {
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            Dialler::LeafNorth | Dialler::LeafInner => vec![
                unix_forwarder(&format!("{prefix}-north"), remotes[0].1.clone()),
                tcp_forwarder(remotes[1].1.clone()),
            ],
            _ => remotes
                .iter()
                .map(|(_, target)| tcp_forwarder(target.clone()))
                .collect(),
        };
        let mut c = config(mode, &zid(2));
        if let Some(gateway) = gateway.take() {
            c.insert_json5("gateway", &gateway).unwrap();
        }
        let endpoints: Vec<String> = forwarders.iter().map(|f| f.endpoint.to_string()).collect();
        c.insert_json5(
            "connect/endpoints",
            &serde_json::to_string(&endpoints).unwrap(),
        )
        .unwrap();
        let endpoint = match dialler {
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            Dialler::LeafInner => forwarders[1].endpoint.clone(),
            _ => forwarders[0].endpoint.clone(),
        };
        let remote_zids = match dialler {
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            Dialler::LeafNorth => vec![remotes[0].0.zid().into()],
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            Dialler::LeafInner => vec![remotes[1].0.zid().into()],
            _ => remotes.iter().map(|(r, _)| r.zid().into()).collect(),
        };
        Nodes {
            dialler: ztimeout!(RuntimeBuilder::new(c).build()).unwrap(),
            endpoint,
            forwarders,
            remotes: remote_zids,
            _keep: remotes.into_iter().map(|(r, _)| r).collect(),
        }
    }

    fn connections(&self) -> usize {
        self.forwarders.iter().map(Forwarder::connections).sum()
    }

    /// The count of connections of each forwarder.
    fn marks(&self) -> Vec<usize> {
        self.forwarders.iter().map(Forwarder::connections).collect()
    }

    async fn transports(&self) -> Vec<TransportUnicast> {
        let mut live = vec![];
        for t in self.dialler.manager().get_transports_unicast().await {
            if t.get_zid().is_ok_and(|zid| self.remotes.contains(&zid)) {
                live.push(t);
            }
        }
        live
    }

    /// Exactly one reconnection: one transport comes back and stays, over one link, after at
    /// least one connection since `marks` (the counts of connections taken before the close);
    /// no connection is made during a quiet interval after it, so no connector keeps dialling;
    /// and no two of those connections were open at the same time on a forwarder. Returns that
    /// transport.
    ///
    /// The number of connections up to the reconnection is not checked. The single owner of the
    /// reconnection may have to try more than once: the remote may still hold the transport that
    /// was just closed and reject the first attempt (`init_existing_transport_unicast`), and a
    /// leaf router may refuse a new uplink while the old one is being cleaned up. Each time the
    /// owner tries again by its retry policy, once the failed connection is closed. A second
    /// owner dials at the same time as the first, so two connections are open at once; if it
    /// keeps dialling, no quiet interval comes before the deadline. (A second owner of a leaf
    /// uplink does not keep dialling: it waits for the north region to be vacant again.)
    async fn one_reconnection(&self, what: &str, marks: Vec<usize>) -> TransportUnicast {
        let before: usize = marks.iter().sum();
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        let (mut seen, mut since) = (self.connections(), tokio::time::Instant::now());
        loop {
            let live = self.transports().await;
            assert!(live.len() <= 1, "{what}: {} transports", live.len());
            let connections = self.connections();
            if connections != seen {
                (seen, since) = (connections, tokio::time::Instant::now());
            }
            if live.len() == 1 && seen > before && since.elapsed() >= QUIET {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{what}: no reconnection that stays quiet ({} transports, {} connections since \
                 the close): the dialler lost its connector, or a connector keeps dialling",
                live.len(),
                seen - before
            );
            tokio::time::sleep(SLEEP).await;
        }
        for (forwarder, mark) in self.forwarders.iter().zip(marks) {
            assert_eq!(
                forwarder.overlaps_since(mark),
                vec![],
                "{what}: connections open at the same time, by index"
            );
        }
        let live = self.transports().await;
        assert_eq!(live.len(), 1, "{what}: {} transports", live.len());
        assert_eq!(live[0].get_links().unwrap().len(), 1, "{what}: links");
        live[0].clone()
    }
}

async fn one_owner(dialler: Dialler, close: Close, prefix: &str) {
    crate::init_log_from_env_or("error");
    let nodes = Nodes::new(dialler, prefix).await;
    let what = format!("{dialler:?}, close {close:?}");
    let runtime = &nodes.dialler;

    // a connector has just opened a transport, and has taken its callback
    let transport = ztimeout!(runtime
        .manager()
        .open_transport_unicast(nodes.endpoint.clone()))
    .unwrap();
    let marks = nodes.marks();
    let cb = transport.get_callback().unwrap().unwrap();
    let session = Runtime::session_of(&cb).unwrap();
    let insert = || Runtime::insert_dialled_endpoint(session, &nodes.endpoint);
    let confirm = || Runtime::confirm_dialled_endpoint(&transport, session, &nodes.endpoint);
    let held = |t: TransportUnicast| async move {
        let gate = gate_deletions(runtime.zid().into());
        let closing = tokio::spawn(async move { t.close().await });
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        while gate.waiting() == 0 {
            assert!(tokio::time::Instant::now() < deadline, "the close stops");
            tokio::time::sleep(SLEEP).await;
        }
        (gate, closing)
    };

    let registered = match close {
        Close::BeforeInsert => {
            ztimeout!(transport.close()).unwrap();
            insert();
            confirm()
        }
        Close::BeforeInsertHeld => {
            let (gate, closing) = held(transport.clone()).await;
            insert();
            let registered = confirm();
            gate.open();
            ztimeout!(closing).unwrap().unwrap();
            registered
        }
        Close::BetweenSteps => {
            insert();
            ztimeout!(transport.close()).unwrap();
            confirm()
        }
        Close::BetweenStepsHeld => {
            insert();
            let (gate, closing) = held(transport.clone()).await;
            let registered = confirm();
            gate.open();
            ztimeout!(closing).unwrap().unwrap();
            registered
        }
        Close::AfterConfirmation => {
            insert();
            let registered = confirm();
            ztimeout!(transport.close()).unwrap();
            registered
        }
    };
    assert_eq!(
        registered.is_err(),
        close.connector_owns(),
        "{what}: owner of the reconnection"
    );
    assert!(
        zread!(session.endpoints).is_empty(),
        "{what}: the endpoint stays in the closed session"
    );
    if registered.is_err() {
        // a registration that fails is an open that fails: the connector dials again, by its
        // retry policy (`peers_connector_retry`)
        let (runtime, endpoint) = (runtime.clone(), nodes.endpoint.clone());
        tokio::spawn(async move { runtime.peer_connector_retry(endpoint).await });
    }
    let transport = nodes.one_reconnection(&what, marks).await;

    // the endpoint is registered in the new session: it dials again at the next close
    let marks = nodes.marks();
    ztimeout!(transport.close()).unwrap();
    nodes
        .one_reconnection(&format!("{what}, next close"), marks)
        .await;
}

macro_rules! one_owner_tests {
    ($($name:ident: $dialler:expr, $close:expr, $prefix:literal;)*) => {$(
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            one_owner($dialler, $close, $prefix).await;
        }
    )*};
}

one_owner_tests! {
    router_close_before_insert: Dialler::Router, Close::BeforeInsert, "4e01";
    router_close_before_insert_held: Dialler::Router, Close::BeforeInsertHeld, "4e02";
    router_close_between_steps: Dialler::Router, Close::BetweenSteps, "4e03";
    router_close_between_steps_held: Dialler::Router, Close::BetweenStepsHeld, "4e04";
    router_close_after_confirmation: Dialler::Router, Close::AfterConfirmation, "4e05";
    client_close_before_insert: Dialler::Client, Close::BeforeInsert, "4e21";
    client_close_before_insert_held: Dialler::Client, Close::BeforeInsertHeld, "4e22";
    client_close_between_steps: Dialler::Client, Close::BetweenSteps, "4e23";
    client_close_between_steps_held: Dialler::Client, Close::BetweenStepsHeld, "4e24";
    client_close_after_confirmation: Dialler::Client, Close::AfterConfirmation, "4e25";
}

#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
one_owner_tests! {
    leaf_north_close_before_insert: Dialler::LeafNorth, Close::BeforeInsert, "4e41";
    leaf_north_close_before_insert_held: Dialler::LeafNorth, Close::BeforeInsertHeld, "4e42";
    leaf_north_close_between_steps: Dialler::LeafNorth, Close::BetweenSteps, "4e43";
    leaf_north_close_between_steps_held: Dialler::LeafNorth, Close::BetweenStepsHeld, "4e44";
    leaf_north_close_after_confirmation: Dialler::LeafNorth, Close::AfterConfirmation, "4e45";
    leaf_inner_close_before_insert: Dialler::LeafInner, Close::BeforeInsert, "4e61";
    leaf_inner_close_before_insert_held: Dialler::LeafInner, Close::BeforeInsertHeld, "4e62";
    leaf_inner_close_between_steps: Dialler::LeafInner, Close::BetweenSteps, "4e63";
    leaf_inner_close_between_steps_held: Dialler::LeafInner, Close::BetweenStepsHeld, "4e64";
    leaf_inner_close_after_confirmation: Dialler::LeafInner, Close::AfterConfirmation, "4e65";
}

/// A public client whose `allOf` group has two locators of one router, through the real startup
/// and retry callers (`zenoh::open`): A connects, B is held in retry by the startup connector,
/// the router closes the client's transport, then B is released.
///
/// The close hands A to a reconnection batch, which dials the configured endpoints until one
/// succeeds, while the startup connector still owns B: until the startup ends, B has two
/// owners. This overlap predates the registration fix, which gives each registration one owner;
/// the test pins what holds around it, with the attempts counted per endpoint from before the
/// close: A is dialled exactly once to reconnect, B's startup connector ends once B connects,
/// no connector keeps dialling, data is routed, and the next close reconnects again.
#[cfg(feature = "transport_multilink")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_with_a_locator_in_retry_reconnects_when_its_router_closes_it() {
    crate::init_log_from_env_or("error");
    let mut r = config("router", "4e81");
    r.insert_json5("transport/unicast/max_links", "2").unwrap();
    let mut router = ztimeout!(RuntimeBuilder::new(r).build()).unwrap();
    ztimeout!(router.start()).unwrap();
    let mut addresses = vec![];
    for _ in 0..3 {
        let locator = ztimeout!(router
            .manager()
            .add_listener("tcp/127.0.0.1:0".parse().unwrap()))
        .unwrap();
        addresses.push(locator.address().to_string());
    }
    let (a, b) = (
        tcp_forwarder(addresses[0].clone()),
        tcp_forwarder(addresses[1].clone()),
    );
    b.held.store(true, Ordering::SeqCst);

    let client_zid: ZenohIdProto = "4e82".parse().unwrap();
    let mut c = config("client", "4e82");
    c.insert_json5("transport/unicast/max_links", "2").unwrap();
    c.insert_json5("connect/timeout_ms", "{ client: -1 }")
        .unwrap();
    c.insert_json5(
        "connect/endpoints",
        &format!(
            r#"[{{ strategy: "allOf", locators: ["{}", "{}"] }}]"#,
            a.endpoint, b.endpoint
        ),
    )
    .unwrap();
    // the startup ends once both locators are connected
    let opening = tokio::spawn(async move { crate::open(c).await });

    let client_transport = || async {
        router
            .manager()
            .get_transports_unicast()
            .await
            .into_iter()
            .find(|t| t.get_zid().is_ok_and(|zid| zid == client_zid))
    };
    let a_n = || a.connections();
    let b_n = || b.connections();
    // A connected, B failed at least twice: its startup connector retries it
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while b_n() < 2 {
        assert!(tokio::time::Instant::now() < deadline, "B is not retried");
        tokio::time::sleep(SLEEP).await;
    }
    let transport = client_transport()
        .await
        .expect("the client is connected by A");
    assert_eq!(a_n(), 1, "A dialled once at startup");
    assert!(!opening.is_finished(), "the startup waits for B");

    // the router closes the client: A is dialled again, once, while B is still held
    let (a0, b0) = (a_n(), b_n());
    ztimeout!(transport.close()).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while client_transport().await.is_none() {
        assert!(tokio::time::Instant::now() < deadline, "no reconnection");
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(a_n() - a0, 1, "A dialled exactly once to reconnect");
    assert!(b_n() > b0, "B is still retried while held");

    // B released: the startup connector connects it, the startup ends, and nothing keeps dialling
    b.held.store(false, Ordering::SeqCst);
    let client = ztimeout!(opening).unwrap().unwrap();
    let (a1, b1) = (a_n(), b_n());
    tokio::time::sleep(QUIET).await;
    assert_eq!((a_n(), b_n()), (a1, b1), "a connector keeps dialling");
    let transport = client_transport().await.expect("the client is connected");
    assert_eq!(transport.get_links().unwrap().len(), 2, "A and B links");

    // data is routed through the router
    let mut s = config("client", "4e83");
    s.insert_json5("connect/endpoints", &format!(r#"["tcp/{}"]"#, addresses[2]))
        .unwrap();
    let subscriber_session = ztimeout!(crate::open(s)).unwrap();
    let received = |client: crate::Session, subscriber_session: crate::Session| async move {
        let subscriber =
            ztimeout!(subscriber_session.declare_subscriber("test/registration")).unwrap();
        let deadline = tokio::time::Instant::now() + TIMEOUT;
        loop {
            ztimeout!(client.put("test/registration", "x")).unwrap();
            if tokio::time::timeout(SLEEP, subscriber.recv_async())
                .await
                .is_ok()
            {
                break;
            }
            assert!(tokio::time::Instant::now() < deadline, "data is not routed");
        }
        ztimeout!(subscriber.undeclare()).unwrap();
        (client, subscriber_session)
    };
    let (client, subscriber_session) = received(client, subscriber_session).await;

    // the next close reconnects again, with exactly one attempt in all
    let before = a_n() + b_n();
    ztimeout!(transport.close()).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while client_transport().await.is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no reconnection at the next close"
        );
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(QUIET).await;
    assert_eq!(
        a_n() + b_n() - before,
        1,
        "one attempt to reconnect at the next close"
    );
    let (client, subscriber_session) = received(client, subscriber_session).await;
    ztimeout!(client.close()).unwrap();
    ztimeout!(subscriber_session.close()).unwrap();
}
