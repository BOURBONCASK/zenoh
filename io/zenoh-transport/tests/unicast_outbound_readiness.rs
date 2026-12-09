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

//! An outbound link must be written again once its socket has room, even
//! while every worker of the runtime that opened it is busy waiting.
//!
//! Tokio delivers a socket's readiness through the I/O driver of the runtime
//! in which the socket was registered. If a link opened from a task of the
//! `Net` runtime were registered there, a producer that waits synchronously on
//! `Net`'s only worker for room in that link's queue and the link's TX task
//! would wait for each other: the TX task, after a short write, waits for
//! "writable again", which only `Net`'s worker can deliver, and that worker
//! waits for the TX task to free a batch, until `wait_before_close` closes the
//! transport.
//!
//! Sequence, each step checked before the next:
//! 1. the link is opened from a task of the `Net` runtime and a producer on
//!    `Net` pushes blocking messages to it; it must have pushed some;
//! 2. a proxy in front of the listener stops reading and confirms it, then
//!    confirms that unread data is waiting for it (the link's socket is
//!    being held back by TCP flow control);
//! 3. the producer is seen inside one push that has not returned for 0.5 s
//!    while its count does not move (the queue is full);
//! 4. the proxy reads again; the producer must complete a push within 2 s of
//!    that moment, half of `wait_before_close`.
//!
//! Step 3 and the deadline of step 4 are times, so this is a regression test
//! with timing margins, not a proof. On code with the defect it fails at step
//! 4, because the blocked push only returns, failed, at `wait_before_close`,
//! or earlier, when a short write during steps 1-3 already closes the link.
//!
//! With the `uring` feature, the test also checks that the connecting manager
//! runs an io_uring backend of its own (each manager starts one, or falls back
//! to Tokio on its own), since the TCP link then re-registers its socket while
//! the link is set up.
//!
//! The process runs with a `Net` runtime of exactly one worker: the test sets
//! `ZENOH_RUNTIME` before any thread is started and checks it (nextest runs
//! each test in a process of its own; this file holds a single test). It runs
//! on Linux only, where it has been checked.

#![cfg(all(feature = "transport_tcp", target_os = "linux"))]

use std::{
    convert::TryFrom,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};
use zenoh_link::EndPoint;
use zenoh_protocol::{
    core::{CongestionControl, Priority, WhatAmI, ZenohIdProto},
    network::{push::ext::QoSType, NetworkMessage, Push},
};
use zenoh_result::ZResult;
use zenoh_runtime::ZRuntime;
use zenoh_transport::{
    multicast::TransportMulticast,
    unicast::{TransportManagerBuilderUnicast, TransportUnicast},
    DummyTransportPeerEventHandler, TransportEventHandler, TransportManager,
    TransportMulticastEventHandler, TransportPeer, TransportPeerEventHandler,
};

const WAIT_BEFORE_CLOSE: Duration = Duration::from_secs(4);
// A push that has not returned for this long, with no other push completing, is waiting for room.
const BLOCKED: Duration = Duration::from_millis(500);
// After the proxy reads again, a push must complete within this time: half of WAIT_BEFORE_CLOSE.
const RESUME: Duration = Duration::from_secs(2);
const STEP_TIMEOUT: Duration = Duration::from_secs(20);
const TEST_TIMEOUT: Duration = Duration::from_secs(60);
const PAYLOAD: usize = 60_000;
// The connecting socket's send buffer, a value measured on a production link.
const SNDBUF: usize = 46_080;

#[derive(Default)]
struct SHDummy;

impl TransportEventHandler for SHDummy {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        Ok(Arc::new(DummyTransportPeerEventHandler))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

/// What the proxy reports about its side facing the link.
#[derive(Default)]
struct ProxyState {
    /// It has stopped reading: no read is pending.
    stalled: AtomicBool,
    /// While stopped, it saw unread data waiting.
    data_waiting: AtomicBool,
}

/// A TCP proxy that stops reading from the connecting side while `stall` is
/// true. Its read is cancelled when the stall is requested, so nothing is read
/// after it reports `stalled`.
fn spawn_stallable_proxy(
    listener: TcpListener,
    target_addr: String,
    stall: watch::Receiver<bool>,
    state: Arc<ProxyState>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (downstream, _) = listener.accept().await.unwrap();
        let upstream = TcpStream::connect(target_addr).await.unwrap();
        let (mut down_rx, mut down_tx) = downstream.into_split();
        let (mut up_rx, mut up_tx) = upstream.into_split();

        let forward = async move {
            let mut stall = stall;
            let mut buf = [0u8; 16384];
            loop {
                if *stall.borrow_and_update() {
                    state.stalled.store(true, Ordering::SeqCst);
                    let mut probe = [0u8; 1];
                    tokio::select! {
                        r = down_rx.peek(&mut probe) => {
                            if matches!(r, Ok(n) if n > 0) {
                                state.data_waiting.store(true, Ordering::SeqCst);
                            }
                            // Data stays unread: wait for the stall to end.
                            if stall.wait_for(|s| !*s).await.is_err() {
                                break;
                            }
                        }
                        r = stall.changed() => if r.is_err() { break },
                    }
                    state.stalled.store(false, Ordering::SeqCst);
                    continue;
                }
                tokio::select! {
                    r = down_rx.read(&mut buf) => match r {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if up_tx.write_all(&buf[..n]).await.is_err() {
                                break;
                            }
                        }
                    },
                    // Cancels the pending read (cancel-safe) when a stall is requested.
                    r = stall.changed() => if r.is_err() { break },
                }
            }
        };
        let backward = async move {
            let _ = tokio::io::copy(&mut up_rx, &mut down_tx).await;
        };
        tokio::join!(forward, backward);
    })
}

fn make_message() -> NetworkMessage {
    NetworkMessage::from(Push {
        wire_expr: "test".into(),
        ext_qos: QoSType::new(Priority::Data, CongestionControl::Block, false),
        ..Push::from(vec![0u8; PAYLOAD])
    })
}

fn manager(zid: u8) -> TransportManager {
    TransportManager::builder()
        .whatami(WhatAmI::Router)
        .zid(ZenohIdProto::try_from([zid]).unwrap())
        .unicast(TransportManagerBuilderUnicast::default())
        .wait_before_close(WAIT_BEFORE_CLOSE)
        .build_test(Arc::new(SHDummy))
        .unwrap()
}

/// Number of io_uring instances open in this process.
#[cfg(feature = "uring")]
fn io_uring_instances() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
        .filter(|target| target.to_string_lossy().contains("io_uring"))
        .count()
}

/// Waits for a step's condition. A failed push means that the transport was
/// closed: that is the defect itself, reported as such.
async fn wait_until(what: &str, producer: &Producer, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + STEP_TIMEOUT;
    while !condition() {
        assert!(
            !producer.failed.load(Ordering::SeqCst),
            "a push failed, so the link was closed, before this step was reached: {what}; \
             the link's TX task was not told that its socket had room"
        );
        assert!(
            Instant::now() < deadline,
            "precondition not reached: {what}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// What the producer reports.
#[derive(Default)]
struct Producer {
    pushed: AtomicU64,
    failed: AtomicBool,
    /// When the push in progress started, if one is in progress.
    in_push_since: Mutex<Option<Instant>>,
    /// When each push completed.
    completed: Mutex<Vec<Instant>>,
}

#[test]
fn an_outbound_link_is_written_again_while_the_runtime_that_opened_it_waits() {
    // The condition under test: one worker on the `Net` runtime, no hand-over,
    // whatever the environment says. Set before any thread exists.
    std::env::set_var("ZENOH_RUNTIME", "(net: (worker_threads: 1))");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::time::timeout(TEST_TIMEOUT, run())
            .await
            .expect("the test did not finish within its deadline")
    });
}

async fn run() {
    zenoh_util::init_log_from_env_or("error");
    assert_eq!(
        ZRuntime::Net.metrics().num_workers(),
        1,
        "precondition: the Net runtime must have one worker"
    );

    let listener_manager = manager(1);
    let locator = listener_manager
        .add_listener("tcp/127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let target = locator.address().to_string();

    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let (stall, stall_rx) = watch::channel(false);
    let proxy_state = Arc::new(ProxyState::default());
    let proxy = spawn_stallable_proxy(proxy_listener, target, stall_rx, proxy_state.clone());

    // The link is opened from a task of the Net runtime, as a router's connector does.
    #[cfg(feature = "uring")]
    let rings_before = io_uring_instances();
    let connect_manager = manager(2);
    // The listener's manager is still alive: an increase is the connecting
    // manager's own backend.
    #[cfg(feature = "uring")]
    assert!(
        io_uring_instances() > rings_before,
        "precondition: the connecting manager has no io_uring backend of its own \
         ({rings_before} io_uring instances before it was built, none added)"
    );
    let endpoint: EndPoint = format!("tcp/{proxy_addr}#so_sndbuf={SNDBUF}")
        .parse()
        .unwrap();
    let transport = {
        let connect_manager = connect_manager.clone();
        ZRuntime::Net
            .spawn(async move { connect_manager.open_transport_unicast(endpoint).await })
            .await
            .unwrap()
            .unwrap()
    };

    // 1. A producer on Net's only worker, waiting synchronously whenever the queue is full.
    let producer = Arc::new(Producer::default());
    let stop = Arc::new(AtomicBool::new(false));
    let producer_task = {
        let (producer, stop, transport) = (producer.clone(), stop.clone(), transport.clone());
        ZRuntime::Net.spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                *producer.in_push_since.lock().unwrap() = Some(Instant::now());
                let res = transport.schedule(make_message().as_mut());
                *producer.in_push_since.lock().unwrap() = None;
                match res {
                    Ok(true) => {
                        producer.completed.lock().unwrap().push(Instant::now());
                        producer.pushed.fetch_add(1, Ordering::SeqCst);
                    }
                    _ => {
                        producer.failed.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            }
        })
    };
    wait_until(
        "the producer pushed while the proxy reads",
        &producer,
        || producer.pushed.load(Ordering::SeqCst) >= 4,
    )
    .await;

    // 2. The proxy stops reading, and data waits for it.
    stall.send(true).unwrap();
    wait_until("the proxy stopped reading", &producer, || {
        proxy_state.stalled.load(Ordering::SeqCst)
    })
    .await;
    wait_until("unread data waits at the proxy", &producer, || {
        proxy_state.data_waiting.load(Ordering::SeqCst)
    })
    .await;

    // 3. One push has been in progress for BLOCKED and no push completed meanwhile.
    wait_until("a push is waiting for room", &producer, || {
        let since = *producer.in_push_since.lock().unwrap();
        let last = producer.completed.lock().unwrap().last().copied();
        let quiet = match last {
            None => true,
            Some(l) => l.elapsed() >= BLOCKED,
        };
        matches!(since, Some(s) if s.elapsed() >= BLOCKED) && quiet
    })
    .await;

    // 4. The proxy reads again; a push must complete before RESUME has passed.
    let before = producer.pushed.load(Ordering::SeqCst);
    let resumed_at = Instant::now();
    stall.send(false).unwrap();
    while producer.pushed.load(Ordering::SeqCst) == before
        && !producer.failed.load(Ordering::SeqCst)
        && resumed_at.elapsed() < WAIT_BEFORE_CLOSE * 2
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The first push completed after the proxy read again.
    let completed_after = producer
        .completed
        .lock()
        .unwrap()
        .iter()
        .find(|t| **t >= resumed_at)
        .map(|t| t.saturating_duration_since(resumed_at));
    let failed = producer.failed.load(Ordering::SeqCst);

    stop.store(true, Ordering::SeqCst);
    proxy.abort();
    let _ = proxy.await;
    let _ = tokio::time::timeout(WAIT_BEFORE_CLOSE * 2, producer_task).await;
    let _ = tokio::time::timeout(Duration::from_secs(10), connect_manager.close()).await;
    let _ = tokio::time::timeout(Duration::from_secs(10), listener_manager.close()).await;

    match completed_after {
        Some(after) => assert!(
            after <= RESUME,
            "a push completed {after:?} after the proxy read again, later than {RESUME:?}: \
             the link's TX task was not told in time that its socket had room"
        ),
        None => panic!(
            "no push completed after the proxy read again (a push failed: {failed}): the \
             link's TX task was not told that its socket had room"
        ),
    }
}
