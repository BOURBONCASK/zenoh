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

//! `TransportUnicast::has_one_ordered_stream` on real TCP links: what a caller sees when the
//! transport is created, and that it is a classification of the current links, which admission
//! does not keep (a link dialed the other way still joins without multilink).
#![cfg(all(feature = "transport_tcp", feature = "transport_multilink"))]
use std::{
    any::Any,
    convert::TryFrom,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use zenoh_core::ztimeout;
use zenoh_link::Link;
use zenoh_protocol::{
    core::{EndPoint, WhatAmI, ZenohIdProto},
    network::NetworkMessageMut,
};
use zenoh_result::ZResult;
use zenoh_test::get_free_tcp_port;
use zenoh_transport::{
    multicast::TransportMulticast, unicast::TransportUnicast, TransportEventHandler,
    TransportManager, TransportMulticastEventHandler, TransportPeer, TransportPeerEventHandler,
};

const TIMEOUT: Duration = Duration::from_secs(60);

/// Records the capability when the transport is handed to its handler, where a router creates
/// its face.
#[derive(Default)]
struct Handler {
    observed: Mutex<Vec<bool>>,
}

impl TransportEventHandler for Handler {
    fn new_unicast(
        &self,
        _peer: TransportPeer,
        transport: TransportUnicast,
    ) -> ZResult<Arc<dyn TransportPeerEventHandler>> {
        self.observed
            .lock()
            .unwrap()
            .push(transport.has_one_ordered_stream()?);
        Ok(Arc::new(Peer))
    }

    fn new_multicast(
        &self,
        _transport: TransportMulticast,
    ) -> ZResult<Arc<dyn TransportMulticastEventHandler>> {
        panic!();
    }
}

struct Peer;

impl TransportPeerEventHandler for Peer {
    fn handle_message(&self, _msg: NetworkMessageMut) -> ZResult<()> {
        Ok(())
    }
    fn new_link(&self, _link: Link) {}
    fn del_link(&self, _link: Link) {}
    fn closed(&self) {}
    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Node {
    zid: ZenohIdProto,
    manager: TransportManager,
    handler: Arc<Handler>,
    port: u16,
}

async fn node(id: u8, max_links: usize) -> Node {
    let zid = ZenohIdProto::try_from([id]).unwrap();
    let handler = Arc::new(Handler::default());
    let manager = TransportManager::builder()
        .whatami(WhatAmI::Peer)
        .zid(zid)
        .unicast(TransportManager::config_unicast().max_links(max_links))
        .build_test(handler.clone())
        .unwrap();
    let port = get_free_tcp_port();
    let endpoint: EndPoint = format!("tcp/127.0.0.1:{port}").parse().unwrap();
    ztimeout!(manager.add_listener(endpoint)).unwrap();
    Node {
        zid,
        manager,
        handler,
        port,
    }
}

fn endpoint(port: u16, metadata: &str) -> EndPoint {
    format!("tcp/127.0.0.1:{port}{metadata}").parse().unwrap()
}

async fn eventually<F, Fut>(what: &str, pred: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !pred().await {
        assert!(tokio::time::Instant::now() < deadline, "timeout: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// B dials A, then A dials B back with `reverse`; returns A's transport for B.
async fn reverse_link(max_links: usize, reverse: &str) -> (Node, Node, TransportUnicast) {
    let a = node(2, max_links).await;
    let b = node(3, max_links).await;
    ztimeout!(b.manager.open_transport_unicast(endpoint(a.port, ""))).unwrap();
    let (ha, hb) = (a.handler.clone(), b.handler.clone());
    eventually("both transports", || {
        let (ha, hb) = (ha.clone(), hb.clone());
        async move {
            ha.observed.lock().unwrap().len() == 1 && hb.observed.lock().unwrap().len() == 1
        }
    })
    .await;
    let ta = ztimeout!(a.manager.get_transport_unicast(&b.zid)).unwrap();
    ztimeout!(a.manager.open_transport_unicast(endpoint(b.port, reverse))).unwrap();
    let t = ta.clone();
    eventually("two links", || {
        let t = t.clone();
        async move { t.get_links().unwrap().len() == 2 }
    })
    .await;
    (a, b, ta)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_classify_the_current_links_and_admit_a_reverse_link_as_before() {
    // one plain TCP link: one ordered stream when the transport is handed over
    let (a, b, ta) = reverse_link(1, "?prio=1-7").await;
    assert_eq!(*a.handler.observed.lock().unwrap(), [true]);
    assert_eq!(*b.handler.observed.lock().unwrap(), [true]);
    // the reverse link of another class joined (admission unchanged): no longer one stream
    assert!(!ta.has_one_ordered_stream().unwrap());
    let tb = ztimeout!(b.manager.get_transport_unicast(&a.zid)).unwrap();
    assert!(!tb.has_one_ordered_stream().unwrap());
}

#[cfg(feature = "transport_multilink")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_with_multilink_the_transport_is_never_one_ordered_stream() {
    let (a, b, ta) = reverse_link(2, "").await;
    assert_eq!(*a.handler.observed.lock().unwrap(), [false]);
    assert_eq!(*b.handler.observed.lock().unwrap(), [false]);
    assert!(!ta.has_one_ordered_stream().unwrap());
}
