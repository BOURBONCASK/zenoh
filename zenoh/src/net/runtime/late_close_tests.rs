//! Regression test: a late close of a transport whose last link
//! was removed must not remove the router adjacency of the transport that replaced it.
//!
//! Router A accepts router B through a forwarder. A removes its only link to B and is held, by
//! the last-link gate, before that removal deletes the transport. Another teardown closes the
//! same transport and ends (the close that an abandoned initialisation runs). B redials, A
//! accepts the replacement, and A's router graph has its edge to B again. Then the gate opens and
//! the held removal deletes the old transport. The test checks, on A: the replacement is
//! registered, A's graph keeps its edge to B, and a query and a put declared after that route
//! across. The control opens the gate before B redials.

use std::{
    io,
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    thread::JoinHandle,
    time::Duration,
};

use zenoh_core::{zread, ztimeout};
use zenoh_protocol::core::ZenohIdProto;
use zenoh_transport::unicast::test_helpers::gate_last_link_removals;

use crate::{net::runtime::Runtime, Config};

const TIMEOUT: Duration = Duration::from_secs(20);
const SLEEP: Duration = Duration::from_millis(20);
const RETRY: &str = r#"{ period_init_ms: 100, period_max_ms: 400, period_increase_factor: 2 }"#;

fn config(zid: &str) -> Config {
    let mut c = Config::default();
    c.insert_json5("mode", r#""router""#).unwrap();
    c.insert_json5("id", &format!(r#""{zid}""#)).unwrap();
    c.insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    c.insert_json5("scouting/gossip/enabled", "false").unwrap();
    c.insert_json5("listen/endpoints", "[]").unwrap();
    c.insert_json5("connect/retry", RETRY).unwrap();
    c
}

/// Forwards connections to `target`; while `held`, closes each one at once. Dropping it stops
/// the accept loop, shuts the forwarded streams down and joins every thread it started.
struct Forwarder {
    endpoint: String,
    connections: Arc<AtomicUsize>,
    held: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    streams: Arc<Mutex<Vec<TcpStream>>>,
    threads: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept: Option<JoinHandle<()>>,
}

fn forwarder(target: String) -> Forwarder {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("tcp/{}", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let held = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let streams = Arc::new(Mutex::new(Vec::new()));
    let threads = Arc::new(Mutex::new(Vec::new()));
    let (c, h, st) = (connections.clone(), held.clone(), stop.clone());
    let (ss, ts) = (streams.clone(), threads.clone());
    let accept = std::thread::spawn(move || {
        for client in listener.incoming() {
            if st.load(Ordering::SeqCst) {
                return;
            }
            let Ok(client) = client else { continue };
            c.fetch_add(1, Ordering::SeqCst);
            if h.load(Ordering::SeqCst) {
                let _ = client.shutdown(Shutdown::Both);
                continue;
            }
            let Ok(server) = TcpStream::connect(&target) else {
                let _ = client.shutdown(Shutdown::Both);
                continue;
            };
            ss.lock()
                .unwrap()
                .extend([client.try_clone().unwrap(), server.try_clone().unwrap()]);
            ts.lock().unwrap().extend(splice(client, server));
        }
    });
    Forwarder {
        endpoint,
        connections,
        held,
        stop,
        streams,
        threads,
        accept: Some(accept),
    }
}

impl Drop for Forwarder {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // wake the accept loop so that it sees `stop`
        let _ = TcpStream::connect(self.endpoint.trim_start_matches("tcp/"));
        if let Some(accept) = self.accept.take() {
            let _ = accept.join();
        }
        for s in self.streams.lock().unwrap().drain(..) {
            let _ = s.shutdown(Shutdown::Both);
        }
        for t in self.threads.lock().unwrap().drain(..) {
            let _ = t.join();
        }
    }
}

fn splice(client: TcpStream, server: TcpStream) -> [JoinHandle<()>; 2] {
    let (client_out, server_out) = (client.try_clone().unwrap(), server.try_clone().unwrap());
    [
        std::thread::spawn(move || {
            let (mut from, mut to) = (client, server_out);
            let _ = io::copy(&mut from, &mut to);
            let _ = to.shutdown(Shutdown::Write);
        }),
        std::thread::spawn(move || {
            let (mut from, mut to) = (server, client_out);
            let _ = io::copy(&mut from, &mut to);
            let _ = to.shutdown(Shutdown::Write);
        }),
    ]
}

fn static_runtime(s: &crate::Session) -> Runtime {
    s.runtime().static_runtime().unwrap().clone()
}

/// Whether A's router graph has an edge from A to `zid`.
fn edge(rt: &Runtime, zid: &ZenohIdProto) -> bool {
    let tables = zread!(rt.state.router.tables.tables);
    let found = tables
        .hats
        .iter()
        .any(|(_, hat)| hat.links_info().contains_key(zid));
    found
}

async fn wait_for(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !f() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(SLEEP).await;
    }
}

/// A query from A to a queryable that B declares now, and a put from A to a subscriber that B
/// declares now: whether each is answered/received within a few seconds.
async fn routes(a: &crate::Session, b: &crate::Session, key: &str) -> (bool, bool) {
    let qkey = format!("{key}/q");
    let queryable = ztimeout!(b.declare_queryable(&qkey)).unwrap();
    let answer = tokio::spawn(async move {
        while let Ok(q) = queryable.recv_async().await {
            let k = q.key_expr().clone();
            let _ = q.reply(k, "b").await;
        }
    });
    let skey = format!("{key}/s");
    let subscriber = ztimeout!(b.declare_subscriber(&skey)).unwrap();
    let mut query_ok = false;
    let mut put_ok = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline && !(query_ok && put_ok) {
        if !query_ok {
            let replies = ztimeout!(a.get(&qkey).timeout(Duration::from_millis(500))).unwrap();
            if let Ok(r) = replies.recv_async().await {
                query_ok = r.result().is_ok();
            }
        }
        if !put_ok {
            ztimeout!(a.put(&skey, "a")).unwrap();
            put_ok = matches!(
                tokio::time::timeout(Duration::from_millis(200), subscriber.recv_async()).await,
                Ok(Ok(_))
            );
        }
    }
    answer.abort();
    (query_ok, put_ok)
}

/// Runs the schedule; `late`: the held removal deletes the old transport after the replacement
/// is up (the reviewed schedule) rather than before B redials (the control).
async fn run(late: bool, za: &str, zb: &str) {
    let a = ztimeout!(crate::open(config(za))).unwrap();
    let a_rt = static_runtime(&a);
    let a_zid: ZenohIdProto = za.parse().unwrap();
    let b_zid: ZenohIdProto = zb.parse().unwrap();
    let locator = ztimeout!(a_rt
        .manager()
        .add_listener("tcp/127.0.0.1:0".parse().unwrap()))
    .unwrap();
    let fwd = forwarder(locator.address().to_string());
    let mut cb = config(zb);
    cb.insert_json5("connect/endpoints", &format!(r#"["{}"]"#, fwd.endpoint))
        .unwrap();
    let b = ztimeout!(crate::open(cb)).unwrap();

    let transport_to_b = || {
        let m = a_rt.manager().clone();
        let z = b_zid;
        async move { m.get_transport_unicast(&z).await }
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while transport_to_b().await.is_none() || !edge(&a_rt, &b_zid) {
        assert!(tokio::time::Instant::now() < deadline, "A–B never up");
        tokio::time::sleep(SLEEP).await;
    }
    let (q0, p0) = routes(&a, &b, "late/close/before").await;
    assert!(
        q0 && p0,
        "routing A→B before the schedule: query {q0}, put {p0}"
    );

    // 1. A removes its only link to B and is held before the removal deletes the transport
    let gate = gate_last_link_removals(a_zid);
    fwd.held.store(true, Ordering::SeqCst);
    let old = transport_to_b().await.unwrap();
    let link = old.get_links().unwrap().pop().unwrap();
    let mut removal = Some({
        let old = old.clone();
        tokio::spawn(async move { old.close_link(link).await })
    });
    wait_for("the removal reaches the gate", || gate.waiting() == 1).await;

    println!("LATE-CLOSE STEP late={late}: removal held at the gate");
    // 2. an independent teardown closes the same transport and ends
    ztimeout!(old.close()).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while transport_to_b().await.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "old transport stays"
        );
        tokio::time::sleep(SLEEP).await;
    }

    if !late {
        // control: the held removal ends before B can redial
        gate.open();
        ztimeout!(removal.take().unwrap())
            .unwrap()
            .expect("the held removal of the last link failed");
    }

    // 3. B redials; A accepts the replacement and its graph edge to B is back
    let before = fwd.connections.load(Ordering::SeqCst);
    fwd.held.store(false, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while transport_to_b().await.is_none() || !edge(&a_rt, &b_zid) {
        assert!(tokio::time::Instant::now() < deadline, "no replacement");
        tokio::time::sleep(SLEEP).await;
    }
    assert!(fwd.connections.load(Ordering::SeqCst) > before);

    println!(
        "LATE-CLOSE STEP late={late}: replacement up, edge={} — opening the gate",
        edge(&a_rt, &b_zid)
    );
    if late {
        // 4. the held removal goes on and deletes the old transport
        gate.open();
        ztimeout!(removal.take().unwrap())
            .unwrap()
            .expect("the held removal of the last link failed");
    }
    println!("LATE-CLOSE STEP late={late}: held removal ended");
    tokio::time::sleep(Duration::from_millis(500)).await;

    // 5. the replacement: registered, adjacency, routing of new declarations
    let registered = transport_to_b().await.is_some();
    let has_edge = edge(&a_rt, &b_zid);
    let (query, put) = routes(
        &a,
        &b,
        if late {
            "late/close/after"
        } else {
            "late/close/ctl"
        },
    )
    .await;
    println!(
        "LATE-CLOSE RESULT late={late}: replacement registered={registered} A-graph-edge-to-B={has_edge} query A->B={query} put A->B={put}"
    );
    assert!(
        registered && has_edge && query && put,
        "late={late}: registered={registered} edge={has_edge} query={query} put={put}"
    );
    ztimeout!(b.close()).unwrap();
    ztimeout!(a.close()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_close_after_the_replacement_keeps_its_adjacency() {
    crate::init_log_from_env_or("error");
    run(true, "5a01", "5b01").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_close_before_the_replacement_keeps_its_adjacency() {
    crate::init_log_from_env_or("error");
    run(false, "5a02", "5b02").await;
}
