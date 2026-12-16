//
// Copyright (c) 2023 ZettaScale Technology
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
use std::{
    fmt::{self, DebugStruct},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use tokio::sync::MutexGuard as AsyncMutexGuard;
use zenoh_core::zcondfeat;
use zenoh_link::Link;
use zenoh_protocol::{
    core::{Bound, RegionName, WhatAmI, ZenohIdProto},
    network::{NetworkBody, NetworkBodyMut, NetworkMessage, NetworkMessageMut},
    transport::TransportSn,
};
use zenoh_result::ZResult;

use crate::{
    unicast::{
        authentication::TransportAuthId,
        link::LinkUnicastWithOpenAck,
        transport_unicast_inner::{AddLinkResult, TransportStatus, TransportUnicastTrait},
        TransportConfigUnicast, TransportManagerBuilderUnicast, TransportUnicast,
    },
    TransportManager, TransportPeerEventHandler,
};

/// A minimal stub implementation of `TransportUnicastTrait` for use in routing tests.
///
/// All methods panic with `unimplemented!()` except `get_zid`, `get_whatami`, and `schedule`.
/// `schedule` converts each incoming [`NetworkMessageMut`] to an owned [`NetworkMessage`] and
/// calls the `on_schedule` callback provided at construction time, allowing tests to observe
/// every message that the routing layer sends to this face without a real network connection.
pub struct MockTransportUnicastInner {
    zid: ZenohIdProto,
    whatami: WhatAmI,
    on_schedule: Arc<dyn Fn(NetworkMessage) + Send + Sync>,
}

impl fmt::Debug for MockTransportUnicastInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockTransportUnicastInner")
            .field("zid", &self.zid)
            .field("whatami", &self.whatami)
            .field("on_schedule", &"..")
            .finish()
    }
}

#[async_trait]
impl TransportUnicastTrait for MockTransportUnicastInner {
    fn set_callback(&self, _callback: Arc<dyn TransportPeerEventHandler>) {}

    async fn get_status(&self) -> AsyncMutexGuard<'_, TransportStatus> {
        unimplemented!("MockTransportUnicastInner::get_status")
    }

    fn get_zid(&self) -> ZenohIdProto {
        self.zid
    }

    fn get_whatami(&self) -> WhatAmI {
        self.whatami
    }

    fn get_callback(&self) -> Option<Arc<dyn TransportPeerEventHandler>> {
        unimplemented!("MockTransportUnicastInner::get_callback")
    }

    fn get_links(&self) -> Vec<Link> {
        vec![]
    }

    fn get_auth_ids(&self) -> TransportAuthId {
        unimplemented!("MockTransportUnicastInner::get_auth_ids")
    }

    #[cfg(feature = "shared-memory")]
    fn is_shm(&self) -> bool {
        false
    }

    fn is_qos(&self) -> bool {
        false
    }

    fn region_name(&self) -> Option<RegionName> {
        None
    }

    fn get_bound(&self) -> Option<Bound> {
        None
    }

    fn get_config(&self) -> &TransportConfigUnicast {
        unimplemented!("MockTransportUnicastInner::get_config")
    }

    #[cfg(feature = "stats")]
    fn stats(&self) -> zenoh_stats::TransportStats {
        unimplemented!("MockTransportUnicastInner::stats")
    }

    async fn add_link(
        &self,
        _link: LinkUnicastWithOpenAck,
        _other_initial_sn: TransportSn,
        _other_lease: Duration,
    ) -> AddLinkResult {
        unimplemented!("MockTransportUnicastInner::add_link")
    }

    fn schedule(&self, msg: NetworkMessageMut) -> ZResult<bool> {
        let body = match msg.body {
            NetworkBodyMut::Push(p) => NetworkBody::Push(p.clone()),
            NetworkBodyMut::Request(r) => NetworkBody::Request(r.clone()),
            NetworkBodyMut::Response(r) => NetworkBody::Response(r.clone()),
            NetworkBodyMut::ResponseFinal(r) => NetworkBody::ResponseFinal(r.clone()),
            NetworkBodyMut::Interest(i) => NetworkBody::Interest(i.clone()),
            NetworkBodyMut::Declare(d) => NetworkBody::Declare(d.clone()),
            NetworkBodyMut::OAM(o) => NetworkBody::OAM(o.clone()),
        };
        (self.on_schedule)(NetworkMessage {
            body,
            reliability: msg.reliability,
        });
        Ok(true)
    }

    async fn close(&self, _reason: u8) -> ZResult<()> {
        Ok(())
    }

    async fn close_link(&self, _link: Link) -> ZResult<()> {
        Ok(())
    }

    fn add_debug_fields<'a, 'b: 'a, 'c>(
        &self,
        s: &'c mut DebugStruct<'a, 'b>,
    ) -> &'c mut DebugStruct<'a, 'b> {
        s
    }
}

/// Creates a [`TransportUnicast`] backed by a [`MockTransportUnicastInner`].
///
/// Every message that the routing layer sends to this face is converted to an owned
/// [`NetworkMessage`] and forwarded to `on_schedule`.  The caller can use this callback to
/// record or assert on outgoing messages without a real network connection.
///
/// The caller must keep the returned `Arc<MockTransportUnicastInner>` alive for the duration of
/// any operation that uses the `TransportUnicast`, because `TransportUnicast` only holds a `Weak`
/// reference.
pub fn mock_transport_unicast(
    zid: ZenohIdProto,
    whatami: WhatAmI,
    on_schedule: Arc<dyn Fn(NetworkMessage) + Send + Sync>,
) -> (TransportUnicast, Arc<MockTransportUnicastInner>) {
    let inner = Arc::new(MockTransportUnicastInner {
        zid,
        whatami,
        on_schedule,
    });
    let erased: Arc<dyn TransportUnicastTrait> = inner.clone();
    let transport = TransportUnicast::from(&erased);
    (transport, inner)
}

pub fn make_transport_manager_builder(
    #[cfg(feature = "transport_multilink")] max_links: usize,
    lowlatency_transport: bool,
) -> TransportManagerBuilderUnicast {
    let transport = make_basic_transport_manager_builder(lowlatency_transport);

    zcondfeat!(
        "transport_multilink",
        {
            println!("...with max links: {max_links}...");
            transport.max_links(max_links)
        },
        transport
    )
}

pub fn make_basic_transport_manager_builder(
    lowlatency_transport: bool,
) -> TransportManagerBuilderUnicast {
    println!("Create transport manager builder...");
    let config = TransportManager::config_unicast();
    if lowlatency_transport {
        println!("...with LowLatency transport...");
    }
    match lowlatency_transport {
        true => config.lowlatency(true).qos(false),
        false => config,
    }
}

/// State of the declaration gate of one node: the next `DeclareQueryable` that a transport of
/// that node dispatches waits (blocking its reader thread) until the gate opens.
struct DeclareGateState {
    armed: bool,
    open: bool,
    waiting: usize,
}

type DeclareGateCell = std::sync::Arc<(std::sync::Mutex<DeclareGateState>, std::sync::Condvar)>;

static DECLARE_GATES: std::sync::Mutex<Vec<(ZenohIdProto, DeclareGateCell)>> =
    std::sync::Mutex::new(Vec::new());

/// Holds the next queryable declaration that the transports of a node dispatch, see
/// [`gate_next_declare_queryable`].
pub struct DeclareGate {
    zid: ZenohIdProto,
    cell: DeclareGateCell,
}

impl DeclareGate {
    /// The number of readers held at the gate (0 or 1).
    pub fn waiting(&self) -> usize {
        self.cell.0.lock().unwrap().waiting
    }

    /// Lets the held reader go on, and every later declaration.
    pub fn open(&self) {
        let (m, cv) = &*self.cell;
        m.lock().unwrap().open = true;
        cv.notify_all();
    }
}

impl Drop for DeclareGate {
    fn drop(&mut self) {
        self.open();
        DECLARE_GATES
            .lock()
            .unwrap()
            .retain(|(z, c)| !(z == &self.zid && std::sync::Arc::ptr_eq(c, &self.cell)));
    }
}

/// The next `DeclareQueryable` that a unicast transport of node `zid` dispatches to its
/// callback waits, after the callback was taken for its frame, until the gate opens.
pub fn gate_next_declare_queryable(zid: ZenohIdProto) -> DeclareGate {
    let cell: DeclareGateCell = std::sync::Arc::new((
        std::sync::Mutex::new(DeclareGateState {
            armed: true,
            open: false,
            waiting: 0,
        }),
        std::sync::Condvar::new(),
    ));
    DECLARE_GATES.lock().unwrap().push((zid, cell.clone()));
    DeclareGate { zid, cell }
}

pub(crate) fn declare_gate(
    zid: &ZenohIdProto,
    msg: &zenoh_protocol::network::NetworkMessageMut<'_>,
) {
    use zenoh_protocol::network::{DeclareBody, NetworkBodyMut};
    let NetworkBodyMut::Declare(d) = &msg.body else {
        return;
    };
    if !matches!(d.body, DeclareBody::DeclareQueryable(_)) {
        return;
    }
    let cell = {
        let gates = DECLARE_GATES.lock().unwrap();
        match gates.iter().find(|(z, _)| z == zid) {
            Some((_, c)) => c.clone(),
            None => return,
        }
    };
    let (m, cv) = &*cell;
    let mut g = m.lock().unwrap();
    if !g.armed || g.open {
        return;
    }
    g.armed = false;
    if let DeclareBody::DeclareQueryable(q) = &d.body {
        println!(
            "DECLARE-GATE held: scope={} mapping={:?} suffix={:?}",
            q.wire_expr.scope, q.wire_expr.mapping, q.wire_expr.suffix
        );
    }
    g.waiting += 1;
    drop(g);
    // Wait as a blocking section of the runtime, so that the other tasks of this worker (the
    // runtime is shared by every transport of the process) go on meanwhile.
    let wait = || {
        let mut g = m.lock().unwrap();
        while !g.open {
            g = cv.wait(g).unwrap();
        }
        g.waiting -= 1;
    };
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}
