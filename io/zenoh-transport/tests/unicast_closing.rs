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
    unicast::{test_helpers::make_basic_transport_manager_builder, TransportUnicast},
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
    fn closed(&self) {
        self.events.lock().unwrap().push("closed");
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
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
