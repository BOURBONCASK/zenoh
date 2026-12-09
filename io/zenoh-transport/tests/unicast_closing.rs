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
#![cfg(all(feature = "transport_tcp", feature = "test"))]

use std::{
    any::Any,
    convert::TryFrom,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        Arc, Mutex,
    },
    time::Duration,
};

use zenoh_core::ztimeout;
use zenoh_link::{EndPoint, Link};
use zenoh_protocol::{
    core::{WhatAmI, ZenohIdProto},
    network::{NetworkMessage, NetworkMessageMut, Push},
    zenoh::Put,
};
use zenoh_result::ZResult;
use zenoh_test::get_free_tcp_port;
use zenoh_transport::{
    multicast::TransportMulticast,
    unicast::{
        test_helpers::{
            gate_deletions, gate_unregistrations, hold_ingress,
            make_basic_transport_manager_builder,
        },
        TransportUnicast,
    },
    TransportEventHandler, TransportManager, TransportMulticastEventHandler, TransportPeer,
    TransportPeerEventHandler,
};

const TIMEOUT: Duration = Duration::from_secs(60);
const SLEEP: Duration = Duration::from_millis(20);

/// Records the messages and the end of the transports of a manager, in order.
#[derive(Default)]
struct Recorder {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl TransportEventHandler for Recorder {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        Ok(Arc::new(Recorder {
            events: self.events.clone(),
        }))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

impl TransportPeerEventHandler for Recorder {
    fn handle_message(&self, _message: NetworkMessageMut) -> ZResult<()> {
        self.events.lock().unwrap().push("message");
        Ok(())
    }

    fn new_link(&self, _link: Link) {}
    fn del_link(&self, _link: Link) {
        self.events.lock().unwrap().push("del_link");
    }
    fn closing(&self) {
        self.events.lock().unwrap().push("closing");
    }
    fn closed(&self) {
        self.events.lock().unwrap().push("closed");
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug)]
enum Closes {
    /// The remote closes the transport: the node deletes its own on the `Close` it receives.
    Remote,
    /// The node closes the transport itself.
    Local,
}

fn manager(id: u8, lowlatency: bool, handler: Arc<dyn TransportEventHandler>) -> TransportManager {
    TransportManager::builder()
        .whatami(WhatAmI::Router)
        .zid(ZenohIdProto::try_from([id]).unwrap())
        .unicast(make_basic_transport_manager_builder(lowlatency))
        .build_test(handler)
        .unwrap()
}

/// The handler of a transport is told that the transport is closing before the deletion awaits
/// the clean-up of its links and tasks, and that it is closed after. The clean-up is held back
/// for as long as the test wants: `closing` must not wait for it.
async fn closing_is_notified_before_the_clean_up(ids: [u8; 2], lowlatency: bool, closes: Closes) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener = manager(ids[0], lowlatency, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();

    let events = Arc::new(Mutex::new(vec![]));
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let node = manager(
        ids[1],
        lowlatency,
        Arc::new(Recorder {
            events: events.clone(),
        }),
    );
    let transport = ztimeout!(node.open_transport_unicast(endpoint)).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let remote = loop {
        if let Some(remote) = listener.get_transport_unicast(&node_zid).await {
            break remote;
        }
        assert!(tokio::time::Instant::now() < deadline, "no transport");
        tokio::time::sleep(SLEEP).await;
    };

    let gate = gate_deletions(node_zid);
    let closer = tokio::spawn(async move {
        let _ = match closes {
            Closes::Remote => remote.close().await,
            Closes::Local => transport.close().await,
        };
    });

    // the deletion stops before its clean-up
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.waiting() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{closes:?}: the transport is not being deleted"
        );
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(10 * SLEEP).await;
    let seen = events.lock().unwrap().clone();
    assert!(
        seen.contains(&"closing") && !seen.contains(&"closed"),
        "{closes:?}, low latency {lowlatency}: while the clean-up is held back: {seen:?}"
    );

    gate.open();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !events.lock().unwrap().contains(&"closed") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{closes:?}: the transport is not closed"
        );
        tokio::time::sleep(SLEEP).await;
    }
    let seen = events.lock().unwrap().clone();
    let position = |event| seen.iter().position(|e| *e == event).unwrap();
    assert!(position("closing") < position("closed"), "{seen:?}");

    ztimeout!(closer).unwrap();
    ztimeout!(listener.close());
    ztimeout!(node.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_precedes_the_clean_up_when_the_remote_closes() {
    closing_is_notified_before_the_clean_up([0xc1, 0xc2], false, Closes::Remote).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_precedes_the_clean_up_when_the_node_closes() {
    closing_is_notified_before_the_clean_up([0xc3, 0xc4], false, Closes::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_precedes_the_clean_up_of_a_low_latency_transport_when_the_remote_closes() {
    closing_is_notified_before_the_clean_up([0xc5, 0xc6], true, Closes::Remote).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_precedes_the_clean_up_of_a_low_latency_transport_when_the_node_closes() {
    closing_is_notified_before_the_clean_up([0xc7, 0xc8], true, Closes::Local).await;
}

/// A read task took the handler of the transport and has not given it its message yet when the
/// node deletes the transport. The handler is told that the transport is closing at once: the
/// message comes after that notification, whenever the read task goes on. It is told that the
/// transport is closed only once the read tasks have stopped: no message comes after that one.
///
/// So a handler that acts on `closing` must expect messages afterwards, and a handler that acts
/// on `closed` only, as a router does for the face of the transport, gets none on that face.
async fn closed_waits_for_a_read_task_that_holds_the_handler(ids: [u8; 2], lowlatency: bool) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener_zid = ZenohIdProto::try_from([ids[0]]).unwrap();
    let listener = manager(ids[0], lowlatency, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();

    let events = Arc::new(Mutex::new(vec![]));
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let node = manager(
        ids[1],
        lowlatency,
        Arc::new(Recorder {
            events: events.clone(),
        }),
    );
    let transport = ztimeout!(node.open_transport_unicast(endpoint)).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    let remote = loop {
        if let Some(remote) = listener.get_transport_unicast(&node_zid).await {
            break remote;
        }
        assert!(tokio::time::Instant::now() < deadline, "no transport");
        tokio::time::sleep(SLEEP).await;
    };

    // a message of the remote stops in the read task of the node, handler in hand
    let hold = hold_ingress(node_zid, listener_zid, |_| true);
    let mut message = NetworkMessage::from(Push::from(Put::default()));
    remote.schedule(message.as_mut()).unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !hold.holding() {
        assert!(tokio::time::Instant::now() < deadline, "no message held");
        tokio::time::sleep(SLEEP).await;
    }
    assert!(events.lock().unwrap().is_empty());

    // the node deletes the transport
    let closer = tokio::spawn(async move {
        let _ = transport.close().await;
    });
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !events.lock().unwrap().contains(&"closing") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the transport is not being deleted"
        );
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(10 * SLEEP).await;
    let seen = events.lock().unwrap().clone();
    assert!(
        !seen.contains(&"closed") && !seen.contains(&"message"),
        "low latency {lowlatency}: while the read task is held: {seen:?}"
    );

    hold.release();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !events.lock().unwrap().contains(&"closed") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the transport is not closed"
        );
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(10 * SLEEP).await;
    let seen = events.lock().unwrap().clone();
    let position = |event| seen.iter().position(|e| *e == event).unwrap();
    assert!(
        position("closing") < position("message") && position("message") < position("closed"),
        "low latency {lowlatency}: {seen:?}"
    );
    assert_eq!(seen.last(), Some(&"closed"), "{seen:?}");

    ztimeout!(closer).unwrap();
    ztimeout!(listener.close());
    ztimeout!(node.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_waits_for_a_read_task_that_holds_the_handler_and_closing_does_not() {
    closed_waits_for_a_read_task_that_holds_the_handler([0xc9, 0xca], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_waits_for_a_read_task_of_a_low_latency_transport_and_closing_does_not() {
    closed_waits_for_a_read_task_that_holds_the_handler([0xcb, 0xcc], true).await;
}

/// Holds the first `new_link` notification of the transports of a node until it is released,
/// and counts the messages the node hands to its handlers.
#[derive(Default)]
struct FirstLinkHold {
    calls: AtomicUsize,
    entered: AtomicBool,
    released: Mutex<bool>,
    wake: std::sync::Condvar,
    messages: AtomicUsize,
}

impl FirstLinkHold {
    fn entered(&self) -> bool {
        self.entered.load(SeqCst)
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }

    fn messages(&self) -> usize {
        self.messages.load(SeqCst)
    }
}

/// Releases the hold when dropped, so that a failed test does not wait for the held thread.
struct ReleaseOnDrop(Arc<FirstLinkHold>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct HoldsTheFirstLink(Arc<FirstLinkHold>);

impl TransportEventHandler for HoldsTheFirstLink {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        Ok(Arc::new(HoldsTheFirstLink(self.0.clone())))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

impl TransportPeerEventHandler for HoldsTheFirstLink {
    fn handle_message(&self, _message: NetworkMessageMut) -> ZResult<()> {
        self.0.messages.fetch_add(1, SeqCst);
        Ok(())
    }

    fn new_link(&self, _link: Link) {
        let hold = &self.0;
        if hold.calls.fetch_add(1, SeqCst) == 0 {
            hold.entered.store(true, SeqCst);
            let released = hold.released.lock().unwrap();
            let _ = hold
                .wake
                .wait_timeout_while(released, TIMEOUT, |released| !*released)
                .unwrap();
        }
    }

    fn del_link(&self, _link: Link) {}
    fn closed(&self) {}

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// The lease and the open or accept timeout of the nodes of the abandoned-initialisation tests.
const LEASE: Duration = Duration::from_secs(1);
const ESTABLISHMENT_TIMEOUT: Duration = Duration::from_secs(1);
/// How long those tests watch what the nodes see after the initialisation was abandoned.
const WATCH: Duration = Duration::from_secs(10);

fn abandoning_manager(
    id: u8,
    lowlatency: bool,
    handler: Arc<dyn TransportEventHandler>,
) -> TransportManager {
    TransportManager::builder()
        .whatami(WhatAmI::Router)
        .zid(ZenohIdProto::try_from([id]).unwrap())
        .unicast(
            make_basic_transport_manager_builder(lowlatency)
                .lease(LEASE)
                .open_timeout(ESTABLISHMENT_TIMEOUT)
                .accept_timeout(ESTABLISHMENT_TIMEOUT),
        )
        .build_test(handler)
        .unwrap()
}

/// What a node saw while it tried to reach a remote after an abandoned initialisation.
#[derive(Default, Debug)]
struct Watch {
    /// Checks in which a transport was listed and the message sent over it did not arrive.
    listed_but_deaf: usize,
    /// Checks in which the transport listed was the one whose initialisation was abandoned.
    abandoned_still_listed: usize,
    opens: usize,
    failed_opens: usize,
    first_open_error: Option<String>,
    last_open_error: Option<String>,
}

impl Watch {
    async fn open(&mut self, node: &TransportManager, endpoint: &EndPoint) {
        self.opens += 1;
        let error = match tokio::time::timeout(
            2 * ESTABLISHMENT_TIMEOUT,
            node.open_transport_unicast(endpoint.clone()),
        )
        .await
        {
            Ok(Ok(_)) => return,
            Ok(Err(e)) => e.to_string(),
            Err(e) => format!("the open did not return: {e}"),
        };
        self.failed_opens += 1;
        if self.first_open_error.is_none() {
            self.first_open_error = Some(error.clone());
        }
        self.last_open_error = Some(error);
    }
}

/// Whether a message scheduled on `transport` reaches the handlers counted by `hold`.
async fn delivers(transport: &TransportUnicast, hold: &FirstLinkHold) -> bool {
    let before = hold.messages();
    let mut message = NetworkMessage::from(Push::from(Put::default()));
    if transport.schedule(message.as_mut()).is_err() {
        return false;
    }
    let deadline = tokio::time::Instant::now() + 15 * SLEEP;
    while tokio::time::Instant::now() < deadline {
        if hold.messages() > before {
            return true;
        }
        tokio::time::sleep(SLEEP).await;
    }
    false
}

/// A node opens a transport; its open timeout expires after the transport was registered and
/// before its read task started (the handler's notification of the first link is held for
/// longer than the timeout). From then on, the node must be able to reach the remote again
/// within a few leases: a transport with the remote is listed by the node, and a message of the
/// remote over it reaches the node.
async fn an_open_abandoned_before_its_read_task_does_not_leave_its_transport(
    ids: [u8; 2],
    lowlatency: bool,
) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener_zid = ZenohIdProto::try_from([ids[0]]).unwrap();
    let listener = abandoning_manager(ids[0], lowlatency, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let hold = Arc::new(FirstLinkHold::default());
    let _release = ReleaseOnDrop(hold.clone());
    let node = abandoning_manager(
        ids[1],
        lowlatency,
        Arc::new(HoldsTheFirstLink(hold.clone())),
    );

    // the open is cut by its timeout while its first link is being notified
    let opened = ztimeout!(node.open_transport_unicast(endpoint.clone()));
    assert!(
        hold.entered(),
        "the initialisation did not reach the notification of its link: {opened:?}"
    );
    assert!(opened.is_err(), "the open was not cut by its timeout");
    let abandoned = node.get_transport_unicast(&listener_zid).await;
    hold.release();

    let start = tokio::time::Instant::now();
    let mut watch = Watch::default();
    let reached = loop {
        if let Some(transport) = node.get_transport_unicast(&listener_zid).await {
            if let Some(remote) = listener.get_transport_unicast(&node_zid).await {
                if delivers(&remote, &hold).await {
                    break true;
                }
            }
            watch.listed_but_deaf += 1;
            if abandoned.as_ref() == Some(&transport) {
                watch.abandoned_still_listed += 1;
            }
        }
        if start.elapsed() >= WATCH {
            break false;
        }
        watch.open(&node, &endpoint).await;
        tokio::time::sleep(10 * SLEEP).await;
    };
    assert!(
        reached,
        "low latency {lowlatency}: {:?} after an open abandoned between the registration of its \
         transport and the start of its read task (lease {LEASE:?}), the node has no transport \
         with the remote over which a message of the remote arrives. Abandoned transport listed \
         right after the timeout: {}, still listed at the end by the node: {}, by the remote: \
         {}. {watch:?}",
        start.elapsed(),
        abandoned.is_some(),
        node.get_transport_unicast(&listener_zid).await.as_ref() == abandoned.as_ref()
            && abandoned.is_some(),
        listener.get_transport_unicast(&node_zid).await.is_some(),
    );

    ztimeout!(node.close());
    ztimeout!(listener.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_abandoned_before_its_read_task_does_not_leave_its_transport_universal() {
    an_open_abandoned_before_its_read_task_does_not_leave_its_transport([0xe1, 0xe2], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_open_abandoned_before_its_read_task_does_not_leave_its_transport_low_latency() {
    an_open_abandoned_before_its_read_task_does_not_leave_its_transport([0xe3, 0xe4], true).await;
}

/// The same on the side that accepts: the accept timeout of the listener expires after the
/// listener registered the transport and before its read task started. The node that opened it
/// must be able to reach the listener again within a few leases: a message of the node arrives
/// at the listener. The node opens a new transport whenever it has none.
async fn an_accept_abandoned_before_its_read_task_does_not_leave_its_transport(
    ids: [u8; 2],
    lowlatency: bool,
) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener_zid = ZenohIdProto::try_from([ids[0]]).unwrap();
    let hold = Arc::new(FirstLinkHold::default());
    let _release = ReleaseOnDrop(hold.clone());
    let listener = abandoning_manager(
        ids[0],
        lowlatency,
        Arc::new(HoldsTheFirstLink(hold.clone())),
    );
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let node = abandoning_manager(ids[1], lowlatency, Arc::new(Recorder::default()));

    // the listener's accept is cut by its timeout while its first link is being notified
    let opened = ztimeout!(node.open_transport_unicast(endpoint.clone()));
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !hold.entered() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the accept did not reach the notification of its link: {opened:?}"
        );
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(ESTABLISHMENT_TIMEOUT + 10 * SLEEP).await;
    let abandoned = listener.get_transport_unicast(&node_zid).await;
    hold.release();

    let start = tokio::time::Instant::now();
    let mut watch = Watch::default();
    let reached = loop {
        if let Some(transport) = node.get_transport_unicast(&listener_zid).await {
            if delivers(&transport, &hold).await {
                break true;
            }
            watch.listed_but_deaf += 1;
            if abandoned.is_some()
                && listener.get_transport_unicast(&node_zid).await.as_ref() == abandoned.as_ref()
            {
                watch.abandoned_still_listed += 1;
            }
        }
        if start.elapsed() >= WATCH {
            break false;
        }
        if node.get_transport_unicast(&listener_zid).await.is_none() {
            watch.open(&node, &endpoint).await;
        }
        tokio::time::sleep(10 * SLEEP).await;
    };
    assert!(
        reached,
        "low latency {lowlatency}: {:?} after an accept abandoned between the registration of \
         its transport and the start of its read task (lease {LEASE:?}), no message of the node \
         arrives at the listener. Open of the node: {}, abandoned transport listed by the \
         listener right after the timeout: {}, still listed at the end: {}. {watch:?}",
        start.elapsed(),
        if opened.is_ok() {
            "succeeded"
        } else {
            "failed"
        },
        abandoned.is_some(),
        listener.get_transport_unicast(&node_zid).await.as_ref() == abandoned.as_ref()
            && abandoned.is_some(),
    );

    ztimeout!(node.close());
    ztimeout!(listener.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accept_abandoned_before_its_read_task_does_not_leave_its_transport_universal() {
    an_accept_abandoned_before_its_read_task_does_not_leave_its_transport([0xe5, 0xe6], false)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_accept_abandoned_before_its_read_task_does_not_leave_its_transport_low_latency() {
    an_accept_abandoned_before_its_read_task_does_not_leave_its_transport([0xe7, 0xe8], true).await;
}

/// Refuses the first transport it is asked for, accepts the later ones.
struct RefusesTheFirst {
    asked: std::sync::atomic::AtomicUsize,
}

impl TransportEventHandler for RefusesTheFirst {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        _transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        if self.asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            return Err(zenoh_result::zerror!("refused").into());
        }
        Ok(Arc::new(Recorder::default()))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

/// Opens transports from `node` to `endpoint` until one is opened.
async fn reconnect(node: &TransportManager, endpoint: &EndPoint) -> TransportUnicast {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        assert!(tokio::time::Instant::now() < deadline, "cannot reconnect");
        if let Ok(Ok(transport)) = tokio::time::timeout(
            Duration::from_millis(500),
            node.open_transport_unicast(endpoint.clone()),
        )
        .await
        {
            return transport;
        }
        tokio::time::sleep(SLEEP).await;
    }
}

/// The handler of a node refuses a new transport after it is registered. The initialisation
/// closes that transport once; a late removal of it, if there were one, would find the next
/// transport with the same remote registered, and must leave that one alone.
async fn a_refused_transport_is_closed_once_and_leaves_its_successor_registered(
    ids: [u8; 2],
    lowlatency: bool,
) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener_zid = ZenohIdProto::try_from([ids[0]]).unwrap();
    let listener = manager(ids[0], lowlatency, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let node = manager(
        ids[1],
        lowlatency,
        Arc::new(RefusesTheFirst {
            asked: Default::default(),
        }),
    );

    // the first deletion of the refused transport goes on, a later one would wait
    let gate = gate_unregistrations(node_zid, 1);
    let refused = {
        let node = node.clone();
        let endpoint = endpoint.clone();
        tokio::spawn(async move { node.open_transport_unicast(endpoint).await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.arrived() == 0 || node.get_transport_unicast(&listener_zid).await.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "low latency {lowlatency}: the refused transport is not removed"
        );
        tokio::time::sleep(SLEEP).await;
    }
    // give a late deletion, if any, the time to come to the gate
    tokio::time::sleep(25 * SLEEP).await;

    let successor = reconnect(&node, &endpoint).await;
    assert_eq!(
        node.get_transport_unicast(&listener_zid).await.as_ref(),
        Some(&successor)
    );

    gate.open();
    assert!(
        ztimeout!(refused).unwrap().is_err(),
        "low latency {lowlatency}: the refused open succeeded"
    );
    tokio::time::sleep(10 * SLEEP).await;
    assert_eq!(
        node.get_transport_unicast(&listener_zid).await.as_ref(),
        Some(&successor),
        "low latency {lowlatency}: a late deletion of the refused transport removed the next one"
    );
    assert!(successor.get_zid().is_ok());
    assert_eq!(
        gate.arrived(),
        1,
        "low latency {lowlatency}: the refused transport was deleted more than once"
    );

    ztimeout!(node.close());
    ztimeout!(listener.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_transport_is_closed_once_and_leaves_its_successor_registered_universal() {
    a_refused_transport_is_closed_once_and_leaves_its_successor_registered([0xd1, 0xd2], false)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_transport_is_closed_once_and_leaves_its_successor_registered_low_latency() {
    a_refused_transport_is_closed_once_and_leaves_its_successor_registered([0xd3, 0xd4], true)
        .await;
}

/// Two deletions of one transport: the first removes it, the second comes to the removal after
/// the node has opened a new transport with the same remote. The second must leave the new
/// transport registered.
async fn a_late_deletion_leaves_the_next_transport_registered(ids: [u8; 2], lowlatency: bool) {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener_zid = ZenohIdProto::try_from([ids[0]]).unwrap();
    let listener = manager(ids[0], lowlatency, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([ids[1]]).unwrap();
    let node = manager(ids[1], lowlatency, Arc::new(Recorder::default()));
    let old = ztimeout!(node.open_transport_unicast(endpoint.clone())).unwrap();

    // both deletions of the old transport wait before its removal
    let gate = gate_unregistrations(node_zid, 0);
    let first = {
        let old = old.clone();
        tokio::spawn(async move { old.close().await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.waiting() < 1 {
        assert!(tokio::time::Instant::now() < deadline, "no first deletion");
        tokio::time::sleep(SLEEP).await;
    }
    let second = {
        let old = old.clone();
        tokio::spawn(async move { old.close().await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.waiting() < 2 {
        assert!(tokio::time::Instant::now() < deadline, "no second deletion");
        tokio::time::sleep(SLEEP).await;
    }

    // the first one removes it
    gate.let_one_go();
    ztimeout!(first).unwrap().unwrap();
    assert!(node.get_transport_unicast(&listener_zid).await.is_none());

    let next = reconnect(&node, &endpoint).await;
    assert_ne!(next, old);
    assert_eq!(
        node.get_transport_unicast(&listener_zid).await.as_ref(),
        Some(&next)
    );

    // the second one comes late
    gate.open();
    ztimeout!(second).unwrap().unwrap();
    assert_eq!(
        node.get_transport_unicast(&listener_zid).await.as_ref(),
        Some(&next),
        "low latency {lowlatency}: a late deletion of a transport removed the next one"
    );
    assert!(next.get_zid().is_ok());

    ztimeout!(node.close());
    ztimeout!(listener.close());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_deletion_leaves_the_next_transport_registered_universal() {
    a_late_deletion_leaves_the_next_transport_registered([0xd5, 0xd6], false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_deletion_leaves_the_next_transport_registered_low_latency() {
    a_late_deletion_leaves_the_next_transport_registered([0xd7, 0xd8], true).await;
}

/// The initialisation of a new transport is cancelled while it holds the status lock of the
/// transport, and a second link of the same peer waits for that lock to be added to the
/// transport. The second link must be refused: the transport is closed as soon as the
/// initialisation is dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_link_that_waits_for_a_cancelled_initialisation_is_refused() {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let multilink = |id: u8, handler: Arc<dyn TransportEventHandler>| {
        TransportManager::builder()
            .whatami(WhatAmI::Router)
            .zid(ZenohIdProto::try_from([id]).unwrap())
            .unicast(make_basic_transport_manager_builder(false).max_links(2))
            .build_test(handler)
            .unwrap()
    };
    let listener_zid = ZenohIdProto::try_from([0xd9]).unwrap();
    let listener = multilink(0xd9, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([0xda]).unwrap();
    let hold = Arc::new(FirstLinkHold::default());
    let _release = ReleaseOnDrop(hold.clone());
    let node = multilink(0xda, Arc::new(HoldsTheFirstLink(hold.clone())));

    // the initialisation of the transport waits in the notification of its first link
    let creator = {
        let node = node.clone();
        let endpoint = endpoint.clone();
        tokio::spawn(async move { node.open_transport_unicast(endpoint).await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !hold.entered() {
        assert!(tokio::time::Instant::now() < deadline, "no first link");
        tokio::time::sleep(SLEEP).await;
    }

    // a second link: the listener adds it, then the node waits for the status lock to add it
    let second = {
        let node = node.clone();
        let endpoint = endpoint.clone();
        tokio::spawn(async move { node.open_transport_unicast(endpoint).await })
    };
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    loop {
        if let Some(remote) = listener.get_transport_unicast(&node_zid).await {
            if remote.get_links().map(|l| l.len()).unwrap_or(0) == 2 {
                break;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "no second link");
        tokio::time::sleep(SLEEP).await;
    }
    tokio::time::sleep(10 * SLEEP).await;

    creator.abort();
    let _ = creator.await;
    let second = ztimeout!(second).unwrap();
    assert!(
        second.is_err(),
        "a link was added to a transport whose initialisation was cancelled"
    );

    hold.release();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while node.get_transport_unicast(&listener_zid).await.is_some() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the transport of the cancelled initialisation is not deleted"
        );
        tokio::time::sleep(SLEEP).await;
    }

    ztimeout!(node.close());
    ztimeout!(listener.close());
}

/// A deletion that is cancelled while it waits at the unregistration gate of the tests is no
/// longer counted as waiting there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deletion_cancelled_at_the_unregistration_gate_no_longer_waits() {
    zenoh_util::init_log_from_env_or("error");

    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    let listener = manager(0xdb, false, Arc::new(Recorder::default()));
    ztimeout!(listener.add_listener(endpoint.clone())).unwrap();
    let node_zid = ZenohIdProto::try_from([0xdc]).unwrap();
    let node = manager(0xdc, false, Arc::new(Recorder::default()));
    let transport = ztimeout!(node.open_transport_unicast(endpoint)).unwrap();

    let gate = gate_unregistrations(node_zid, 0);
    let closer = tokio::spawn(async move { transport.close().await });
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while gate.waiting() < 1 {
        assert!(tokio::time::Instant::now() < deadline, "no deletion");
        tokio::time::sleep(SLEEP).await;
    }
    closer.abort();
    let _ = closer.await;
    assert_eq!(gate.arrived(), 1);
    assert_eq!(
        gate.waiting(),
        0,
        "a cancelled deletion is still counted as waiting"
    );

    gate.open();
    ztimeout!(node.close());
    ztimeout!(listener.close());
}
