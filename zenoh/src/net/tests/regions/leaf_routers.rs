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

//! `gateway.south[].leaf_routers`: the gateway's router hat for a subregion of leaf routers keeps,
//! from each face, only the state the leaf announces about itself and its link to the gateway.
//!
//! Without it, a gateway installs every link state a router of the region forwards, creates a
//! node for every link a state claims, and keeps a node while any reachable node claims it. A
//! dead router can then be kept alive (and keep its routers and their entities) by the stale
//! claims of others: a "ghost".
//!
//! ```text
//!        G               gateway, south router subregion with `leaf_routers: true`
//!      /   \
//!     A     X            leaves (bridges): each is admitted with its own state only,
//!     :                  and its only kept claim is its link to G
//!     K . . . X          what A forwards about others (K, a gone gateway claiming X) is dropped
//! ```

use std::{collections::HashMap, sync::Arc};

use zenoh_buffers::{writer::HasWriter, ZBuf};
use zenoh_codec::WCodec;
use zenoh_config::ZenohId;
use zenoh_protocol::{
    common::ZExtBody,
    core::{Bound, Region, WhatAmI, ZenohIdProto},
    network::{
        declare::{
            common::ext::WireExprType, queryable::ext::QueryableInfoType, DeclareQueryable,
            UndeclareQueryable,
        },
        ext::{self, NodeIdType},
        oam::{self, id::OAM_LINKSTATE},
        Declare, DeclareBody, Oam,
    },
};
use zenoh_transport::TransportPeerEventHandler;

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, Message, MockFace,
};
use crate::net::{
    codec::Zenoh080Routing,
    protocol::{
        linkstate::{LinkState, LinkStateList},
        network::LeafCounts,
    },
    routing::{
        dispatcher::{resource::Resource, tables::TablesData},
        hat::{router::Hat as RouterHat, Sources},
    },
};

const SOUTH: Region = Region::South {
    id: 0,
    mode: WhatAmI::Router,
};

const LEAF_ON: &str = r#"{ south: [{ filters: [{ modes: ["router"] }], leaf_routers: true }] }"#;
const LEAF_OFF: &str = r#"{ south: [{ filters: [{ modes: ["router"] }] }] }"#;

/// psids that a leaf's own numbering does not use in these tests (it assigns 0 to itself, then
/// 1, 2, ... to the nodes it learns), so that injected states do not collide with real ones.
const P_LEAF: u64 = 200;
const P_G: u64 = 201;
const P_FOREIGN: u64 = 202;
const P_OTHER: u64 = 203;

fn gateway(leaf: bool) -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(if leaf { LEAF_ON } else { LEAF_OFF })
        .build()
}

fn router() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build()
}

/// A new process of `r`: same Zenoh ID, new runtime (sequence numbers start again).
fn restarted(r: &Harness) -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .zid(ZenohId::from(r.zid()))
        .build()
}

/// Connects `south` to the leaf subregion of `gateway`; `a2b` is the gateway's face for `south`.
fn connect_south<'a>(gateway: &'a Harness, south: &'a Harness) -> EstablishedConnection {
    Connection {
        a: gateway,
        a2b: FaceDef::default().mode(WhatAmI::Router).region(SOUTH),
        b: south,
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
    }
    .establish()
}

fn connect_north<'a>(a: &'a Harness, b: &'a Harness) -> EstablishedConnection {
    Connection {
        a,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b,
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish()
}

fn settle<const N: usize>(conns: [&mut EstablishedConnection; N]) {
    EstablishedConnection::bi_fwd_many_unbounded(conns);
}

/// The gateway (side A of `conn`) loses its session with the router (lease expired).
fn expire(conn: &EstablishedConnection) {
    conn.a2b.demux.as_ref().unwrap().closed();
}

/// Both ends see the link of `conn` close (a transport reconnect of the same processes).
fn disconnect(conn: &EstablishedConnection) {
    conn.a2b.demux.as_ref().unwrap().closed();
    conn.b2a.demux.as_ref().unwrap().closed();
}

fn state(psid: u64, sn: u64, zid: ZenohIdProto, links: Vec<u64>, is_gateway: bool) -> LinkState {
    LinkState {
        psid,
        sn,
        zid: Some(zid),
        whatami: Some(WhatAmI::Router),
        locators: None,
        links,
        link_weights: None,
        is_gateway,
    }
}

/// The gateway of `conn` receives `link_states` on its face for the router of `conn`.
fn receive_link_states(conn: &EstablishedConnection, link_states: Vec<LinkState>) {
    let codec = Zenoh080Routing::new();
    let mut buf = ZBuf::empty();
    codec
        .write(&mut buf.writer(), &LinkStateList { link_states })
        .unwrap();
    let msg = Message::Oam(Oam {
        id: OAM_LINKSTATE,
        body: ZExtBody::ZBuf(buf),
        ext_qos: oam::ext::QoSType::OAM,
        ext_tstamp: None,
    });
    EstablishedConnection::inject(&conn.a2b, &msg);
}

/// The gateway of `conn` receives, on its face for the router of `conn`, a queryable
/// declaration (or undeclaration) whose source is the router's node `node_id`.
fn receive_queryable(
    conn: &EstablishedConnection,
    node_id: u16,
    id: u32,
    key: &str,
    undeclare: bool,
) {
    let body = if undeclare {
        DeclareBody::UndeclareQueryable(UndeclareQueryable {
            id,
            ext_wire_expr: WireExprType {
                wire_expr: key.to_string().into(),
            },
        })
    } else {
        DeclareBody::DeclareQueryable(DeclareQueryable {
            id,
            wire_expr: key.to_string().into(),
            ext_info: QueryableInfoType::DEFAULT,
        })
    };
    EstablishedConnection::inject(
        &conn.a2b,
        &Message::Declare(Declare {
            interest_id: None,
            ext_qos: ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: NodeIdType { node_id },
            body,
        }),
    );
}

fn south_hat<R>(g: &Harness, f: impl FnOnce(&mut RouterHat, &mut TablesData) -> R) -> R {
    let mut guard = g.gateway.tables.tables.write().unwrap();
    let tables = &mut *guard;
    let hat = tables.hats[SOUTH]
        .as_any_mut()
        .downcast_mut::<RouterHat>()
        .unwrap();
    f(hat, &mut tables.data)
}

/// Whether the south graph of `g` (or, for a router, any of its router graphs) has a node `zid`.
fn knows_node(h: &Harness, zid: &ZenohIdProto) -> bool {
    let mut found = false;
    h.with_router_hats(|hat, _| found |= hat.net().get_idx(zid).is_some());
    found
}

fn south_nodes(g: &Harness) -> usize {
    south_hat(g, |hat, _| hat.net().graph.node_count())
}

fn has_edge(h: &Harness, a: &ZenohIdProto, b: &ZenohIdProto) -> bool {
    let mut found = false;
    h.with_router_hats(|hat, _| {
        let net = hat.net();
        if let (Some(ia), Some(ib)) = (net.get_idx(a), net.get_idx(b)) {
            found |= net.graph.find_edge(ia, ib).is_some();
        }
    });
    found
}

/// The node `zid` of the south graph of `g`: (sequence number, claimed links, gateway flag).
fn south_node(g: &Harness, zid: &ZenohIdProto) -> Option<(u64, Vec<ZenohIdProto>, bool)> {
    south_hat(g, |hat, _| {
        let net = hat.net();
        net.get_idx(zid).map(|idx| {
            let n = &net.graph[idx];
            (n.sn, n.links.keys().copied().collect(), n.is_gateway)
        })
    })
}

/// Whether the link of `g` to `leaf` binds `psid` to some Zenoh ID.
fn bound(g: &Harness, leaf: &ZenohIdProto, psid: u64) -> Option<ZenohIdProto> {
    south_hat(g, |hat, _| {
        hat.net()
            .get_link_from_zid(leaf)
            .and_then(|link| link.get_zid(&psid).copied())
    })
}

fn counts(g: &Harness, leaf: &ZenohIdProto) -> LeafCounts {
    south_hat(g, |hat, _| hat.leaf_counts_of(leaf)).expect("a live face for the leaf")
}

/// The router sources `h` lists for `key`, as Zenoh ID strings (`Sources` only exposes its
/// content through serialization).
fn routers_of(entities: HashMap<Arc<Resource>, Sources>, key: &str) -> Option<Vec<String>> {
    entities
        .into_iter()
        .find(|(r, _)| r.expr() == key)
        .map(|(_, s)| {
            serde_json::to_value(&s).unwrap()["routers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|z| z.as_str().unwrap().to_string())
                .collect()
        })
}

fn queryable_sources(h: &Harness, key: &str) -> Option<Vec<String>> {
    routers_of(
        h.gateway.tables.tables.read().unwrap().sourced_queryables(),
        key,
    )
}

fn has_queryable(h: &Harness, key: &str) -> bool {
    queryable_sources(h, key).is_some()
}

fn subscriber_sources(h: &Harness, key: &str) -> Option<Vec<String>> {
    routers_of(
        h.gateway
            .tables
            .tables
            .read()
            .unwrap()
            .sourced_subscribers(),
        key,
    )
}

fn token_sources(h: &Harness, key: &str) -> Option<Vec<String>> {
    routers_of(
        h.gateway.tables.tables.read().unwrap().sourced_tokens(),
        key,
    )
}

/// `querier` queries `key` (request id `qid`); `answerer`, which must have received it, replies
/// once and closes it. Returns (requests received by `answerer`, replies and finals received by
/// `querier`).
fn round_trip(
    querier: &MockFace,
    answerer: &MockFace,
    qid: u32,
    key: &str,
    settle_all: &mut dyn FnMut(),
) -> (usize, usize, usize) {
    let before = answerer.recorder().requests().len();
    querier.query(qid, key.to_string());
    settle_all();
    let requests = answerer.recorder().requests();
    let received = requests.len() - before;
    if let Some(r) = requests.last() {
        if received > 0 {
            answerer.reply(r.id, key.to_string());
            answerer.reply_final(r.id);
            settle_all();
        }
    }
    let replies = querier
        .recorder()
        .responses()
        .iter()
        .filter(|r| r.rid == qid)
        .count();
    let finals = querier
        .recorder()
        .response_finals()
        .iter()
        .filter(|r| r.rid == qid)
        .count();
    (received, replies, finals)
}

// --------------------------------------------------------------------------------------------
// Admission of link states
// --------------------------------------------------------------------------------------------

/// A leaf forwards the state of another router and claims it: with the option, no node, no
/// binding, a declaration that uses that router's psid is dropped, and all of it is counted.
/// Without the option (same messages), the gateway installs the foreign node: today's behaviour.
fn foreign_record(leaf: bool) -> (bool, Option<ZenohIdProto>, bool, LeafCounts) {
    let g = gateway(leaf);
    let a = router();
    let foreign = ZenohIdProto::rand();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G, P_FOREIGN], false),
            state(P_G, 0, g.zid(), vec![], true),
            state(P_FOREIGN, 5, foreign, vec![P_LEAF], false),
        ],
    );
    settle([&mut g_a]);
    receive_queryable(&g_a, P_FOREIGN as u16, 7, "foreign/q", false);
    settle([&mut g_a]);

    (
        knows_node(&g, &foreign),
        bound(&g, &a.zid(), P_FOREIGN),
        has_queryable(&g, "foreign/q"),
        counts(&g, &a.zid()),
    )
}

#[test]
fn test_leaf_foreign_record_creates_no_node_and_no_binding() {
    try_init_tracing_subscriber();
    let (node, binding, queryable, c) = foreign_record(true);
    assert!(!node, "the foreign router must not be a node");
    assert_eq!(binding, None, "its psid must not be bound");
    assert!(!queryable, "a declaration sourced at it must be dropped");
    assert_eq!(c.foreign_records, 1);
    assert_eq!(c.foreign_claims, 1);
    assert_eq!(c.foreign_origins, 1);
}

#[test]
fn test_leaf_off_foreign_record_is_installed_as_today() {
    try_init_tracing_subscriber();
    let (node, binding, queryable, c) = foreign_record(false);
    assert!(node);
    assert!(binding.is_some());
    assert!(queryable);
    assert_eq!(
        c,
        LeafCounts::default(),
        "nothing is counted without the option"
    );
}

/// The record filter alone: a foreign record that the leaf does NOT claim (so the claim filter
/// has nothing to drop) still creates no node.
#[test]
fn test_leaf_foreign_record_without_claim_creates_no_node() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let foreign = ZenohIdProto::rand();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(&g_a, vec![state(P_FOREIGN, 5, foreign, vec![], true)]);
    settle([&mut g_a]);

    assert!(!knows_node(&g, &foreign));
    assert_eq!(bound(&g, &a.zid(), P_FOREIGN), None);
    let c = counts(&g, &a.zid());
    assert_eq!((c.foreign_records, c.foreign_claims), (1, 0));
    assert_eq!(south_nodes(&g), 2, "G and A only");
}

/// The claim filter alone: the leaf claims a psid for which it sends no record (an unbound
/// psid): no placeholder node, and the claim to G is kept.
#[test]
fn test_leaf_foreign_claim_without_record_creates_no_placeholder() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G, P_OTHER], false),
            state(P_G, 0, g.zid(), vec![], true),
        ],
    );
    settle([&mut g_a]);

    assert_eq!(south_nodes(&g), 2, "G and A only, no placeholder");
    let (sn, links, _) = south_node(&g, &a.zid()).unwrap();
    assert_eq!(sn, 1_000);
    assert_eq!(links, vec![g.zid()]);
    assert!(has_edge(&g, &g.zid(), &a.zid()));
    let c = counts(&g, &a.zid());
    assert_eq!((c.foreign_records, c.foreign_claims), (0, 1));
}

/// Order within a list does not matter: the leaf's record comes before the record that binds
/// G's psid, and its claim to G is still decoded.
#[test]
fn test_leaf_claim_to_gateway_decoded_whatever_the_order() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G], false),
            state(P_G, 0, g.zid(), vec![], true),
        ],
    );
    settle([&mut g_a]);

    let (_, links, _) = south_node(&g, &a.zid()).unwrap();
    assert_eq!(links, vec![g.zid()]);
    assert_eq!(counts(&g, &a.zid()).missing_claims, 0);
}

/// A leaf announcing itself as a gateway is admitted as a leaf.
#[test]
fn test_leaf_gateway_flag_is_cleared() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G], true),
            state(P_G, 0, g.zid(), vec![], true),
        ],
    );
    settle([&mut g_a]);

    let (_, _, is_gateway) = south_node(&g, &a.zid()).unwrap();
    assert!(!is_gateway);
    assert_eq!(counts(&g, &a.zid()).gateway_flags, 1);
    let gwys = south_hat(&g, |hat, tables| {
        use crate::net::routing::hat::HatBaseTrait;
        hat.gateways_of(tables, &a.zid())
    });
    assert_eq!(gwys, Some(vec![g.zid()]));
}

/// A record about G itself never changes G's own node.
#[test]
fn test_leaf_record_about_gateway_does_not_change_it() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    let before = south_node(&g, &g.zid()).unwrap();

    receive_link_states(
        &g_a,
        vec![
            state(P_G, 1_000_000, g.zid(), vec![P_FOREIGN], false),
            state(P_FOREIGN, 0, ZenohIdProto::rand(), vec![], false),
        ],
    );
    settle([&mut g_a]);

    assert_eq!(south_node(&g, &g.zid()).unwrap(), before);
    assert_eq!(south_nodes(&g), 2);
}

/// A psid of the leaf's numbering that was bound to the leaf, then announced for a foreign
/// router, is unbound: a stale translation cannot be reused.
#[test]
fn test_leaf_rebinding_to_foreign_unbinds() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    receive_link_states(&g_a, vec![state(P_OTHER, 1_000, a.zid(), vec![], false)]);
    settle([&mut g_a]);
    assert_eq!(bound(&g, &a.zid(), P_OTHER), Some(a.zid()));

    receive_link_states(
        &g_a,
        vec![state(P_OTHER, 5, ZenohIdProto::rand(), vec![], false)],
    );
    settle([&mut g_a]);
    assert_eq!(bound(&g, &a.zid(), P_OTHER), None);
    assert_eq!(counts(&g, &a.zid()).rebinds, 1);
}

// --------------------------------------------------------------------------------------------
// Readiness and payload
// --------------------------------------------------------------------------------------------

/// Two clean leaves and a client of G: data and queries flow in both directions, through G and
/// leaf to leaf, and every query completes (reply and final).
#[test]
fn test_leaf_clean_bridges_both_directions() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let b = router();
    let gc = g.new_session();
    let as_ = a.new_session();
    let bs = b.new_session();
    let mut g_a = connect_south(&g, &a);
    let mut g_b = connect_south(&g, &b);
    let mut all = || settle([&mut g_a, &mut g_b]);
    all();

    gc.declare_subscriber(None, 1, "k/g");
    as_.declare_subscriber(None, 1, "k/a");
    bs.declare_queryable(None, 1, "q/b", QueryableInfoType::DEFAULT);
    gc.declare_queryable(None, 2, "q/g", QueryableInfoType::DEFAULT);
    all();

    as_.put("k/g", vec![1]);
    all();
    gc.put("k/a", vec![2]);
    all();
    bs.put("k/a", vec![3]);
    all();
    assert_eq!(gc.recorder().pushes().len(), 1, "leaf -> G's client");
    assert_eq!(
        as_.recorder().pushes().len(),
        2,
        "G's client and the other leaf -> leaf"
    );

    assert_eq!(
        round_trip(&gc, &bs, 11, "q/b", &mut all),
        (1, 1, 1),
        "G's client -> leaf"
    );
    assert_eq!(
        round_trip(&as_, &gc, 12, "q/g", &mut all),
        (1, 1, 1),
        "leaf -> G's client"
    );

    assert_eq!(observed(counts(&g, &a.zid())), LeafCounts::default());
    assert_eq!(observed(counts(&g, &b.zid())), LeafCounts::default());
}

/// The leaf's record does not claim G (it adopted an old state of itself that claims a gone
/// gateway K): G takes the live face as the authority for the claim, counts it, and both
/// directions work.
#[test]
fn test_leaf_missing_claim_uses_the_live_face() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let gc = g.new_session();
    let as_ = a.new_session();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);

    let k = ZenohIdProto::rand();
    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_FOREIGN], false),
            state(P_FOREIGN, 5, k, vec![P_LEAF], true),
        ],
    );
    settle([&mut g_a]);

    let (sn, links, _) = south_node(&g, &a.zid()).unwrap();
    assert_eq!((sn, links), (1_000, vec![g.zid()]));
    assert!(has_edge(&g, &g.zid(), &a.zid()));
    assert!(!knows_node(&g, &k));
    let c = counts(&g, &a.zid());
    assert_eq!(
        (c.missing_claims, c.foreign_records, c.foreign_claims),
        (1, 1, 1)
    );

    let mut all = || settle([&mut g_a]);
    gc.declare_subscriber(None, 1, "k/g");
    as_.declare_subscriber(None, 1, "k/a");
    as_.declare_queryable(None, 2, "q/a", QueryableInfoType::DEFAULT);
    all();
    as_.put("k/g", vec![1]);
    gc.put("k/a", vec![2]);
    all();
    assert_eq!(gc.recorder().pushes().len(), 1);
    assert_eq!(as_.recorder().pushes().len(), 1);
    assert_eq!(round_trip(&gc, &as_, 21, "q/a", &mut all), (1, 1, 1));
}

// --------------------------------------------------------------------------------------------
// Origin of declarations
// --------------------------------------------------------------------------------------------

/// A declaration and an undeclaration sourced at G's own id, from a leaf: rejected and counted,
/// G's own copy untouched.
#[test]
fn test_leaf_gateway_id_is_never_an_origin() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let gc = g.new_session();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    gc.declare_queryable(None, 1, "own/q", QueryableInfoType::DEFAULT);
    settle([&mut g_a]);

    receive_link_states(&g_a, vec![state(P_G, 0, g.zid(), vec![], true)]);
    settle([&mut g_a]);
    assert_eq!(
        bound(&g, &a.zid(), P_G),
        Some(g.zid()),
        "G's binding is kept for decoding"
    );

    let before = queryable_sources(&g, "own/q");
    receive_queryable(&g_a, P_G as u16, 9, "own/q", false);
    receive_queryable(&g_a, P_G as u16, 9, "own/q", true);
    settle([&mut g_a]);

    assert_eq!(counts(&g, &a.zid()).foreign_origins, 2);
    assert_eq!(
        queryable_sources(&g, "own/q"),
        before,
        "G's own entry is untouched"
    );
    // G's client still serves its queryable to the leaf.
    let as_ = a.new_session();
    let mut all = || settle([&mut g_a]);
    assert_eq!(round_trip(&as_, &gc, 31, "own/q", &mut all), (1, 1, 1));
}

/// The gateway of `conn` receives, on its face for the router of `conn`, a subscriber, queryable
/// and token declaration on `key`, all sourced at the router's node `node_id`.
fn receive_all_kinds(conn: &EstablishedConnection, node_id: u16, key: &str) {
    use zenoh_protocol::network::declare::{DeclareSubscriber, DeclareToken};
    for body in [
        DeclareBody::DeclareSubscriber(DeclareSubscriber {
            id: 21,
            wire_expr: format!("{key}/sub").into(),
        }),
        DeclareBody::DeclareQueryable(DeclareQueryable {
            id: 22,
            wire_expr: format!("{key}/qbl").into(),
            ext_info: QueryableInfoType::DEFAULT,
        }),
        DeclareBody::DeclareToken(DeclareToken {
            id: 23,
            wire_expr: format!("{key}/tok").into(),
        }),
    ] {
        EstablishedConnection::inject(
            &conn.a2b,
            &Message::Declare(Declare {
                interest_id: None,
                ext_qos: ext::QoSType::DECLARE,
                ext_tstamp: None,
                ext_nodeid: NodeIdType { node_id },
                body,
            }),
        );
    }
}

/// Declarations from a leaf sourced at G's id or at an unknown node id are dropped before they
/// are registered or propagated: no other region, no other leaf and no north neighbour hears of
/// them (and no assertion fires in debug builds).
#[test]
fn test_leaf_foreign_origin_is_not_propagated() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let b = router();
    let n = router();
    let gc = g.new_session();
    gc.interest_wildcard(
        1,
        zenoh_protocol::network::interest::InterestMode::CurrentFuture,
        zenoh_protocol::network::interest::InterestOptions::ALL,
    );
    let mut g_a = connect_south(&g, &a);
    let mut g_b = connect_south(&g, &b);
    let mut g_n = connect_north(&g, &n);
    settle([&mut g_a, &mut g_b, &mut g_n]);
    receive_link_states(&g_a, vec![state(P_G, 0, g.zid(), vec![], true)]);
    settle([&mut g_a, &mut g_b, &mut g_n]);

    /// For each kind (sub, qbl, tok): whether G declared `key/kind` to its client and to B
    /// (what G sent them), and whether N, north of G, knows that entity.
    fn heard(faces: [&MockFace; 2], n: &Harness, key: &str) -> [[bool; 3]; 3] {
        ["sub", "qbl", "tok"].map(|kind| {
            let k = format!("{key}/{kind}");
            let [c, b] = faces.map(|face| {
                let r = face.recorder();
                match kind {
                    "sub" => r
                        .subscribers()
                        .iter()
                        .any(|d| d.wire_expr.suffix.contains(k.as_str())),
                    "qbl" => r
                        .queryables()
                        .iter()
                        .any(|d| d.wire_expr.suffix.contains(k.as_str())),
                    _ => r
                        .tokens()
                        .iter()
                        .any(|d| d.wire_expr.suffix.contains(k.as_str())),
                }
            });
            let n_knows = match kind {
                "sub" => subscriber_sources(n, &k).is_some(),
                "qbl" => queryable_sources(n, &k).is_some(),
                _ => token_sources(n, &k).is_some(),
            };
            [c, b, n_knows]
        })
    }

    // Control: the same three kinds declared by a session of A are heard everywhere.
    let as_ = a.new_session();
    as_.declare_subscriber(None, 31, "control/sub");
    as_.declare_queryable(None, 32, "control/qbl", QueryableInfoType::DEFAULT);
    as_.declare_token(None, 33, "control/tok");
    settle([&mut g_a, &mut g_b, &mut g_n]);
    assert_eq!(
        heard([&gc, &g_b.a2b], &n, "control"),
        [[true; 3]; 3],
        "control heard by G's client, B and N"
    );

    receive_all_kinds(&g_a, P_G as u16, "as-gateway");
    receive_all_kinds(&g_a, P_FOREIGN as u16, "as-unknown");
    settle([&mut g_a, &mut g_b, &mut g_n]);

    for key in ["as-gateway", "as-unknown"] {
        assert_eq!(
            heard([&gc, &g_b.a2b], &n, key),
            [[false; 3]; 3],
            "{key}: heard by G's client, B or N"
        );
        for kind in ["sub", "qbl", "tok"] {
            let k = format!("{key}/{kind}");
            assert!(
                queryable_sources(&g, &k).is_none()
                    && subscriber_sources(&g, &k).is_none()
                    && token_sources(&g, &k).is_none(),
                "{k} is not registered"
            );
        }
    }
    assert_eq!(counts(&g, &a.zid()).foreign_origins, 6);
}

// --------------------------------------------------------------------------------------------
// Ghosts, departures and stale states of restarted leaves
// --------------------------------------------------------------------------------------------

/// A planted ghost (A forwards K, a gone gateway, claiming X): with the option nothing of it is
/// installed, and when X's face closes X and its goal go.
#[test]
fn test_leaf_ghost_cannot_keep_a_departed_leaf() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let x = router();
    let k = ZenohIdProto::rand();
    let xs = x.new_session();
    let mut g_a = connect_south(&g, &a);
    let mut g_x = connect_south(&g, &x);
    settle([&mut g_a, &mut g_x]);
    xs.declare_queryable(None, 1, "goal/x", QueryableInfoType::DEFAULT);
    settle([&mut g_a, &mut g_x]);
    assert!(has_queryable(&g, "goal/x"));

    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G, P_FOREIGN], false),
            state(P_G, 0, g.zid(), vec![], true),
            state(P_FOREIGN, 5, k, vec![P_LEAF, P_OTHER], true),
            state(P_OTHER, 0, x.zid(), vec![], false),
        ],
    );
    settle([&mut g_a, &mut g_x]);
    assert!(!knows_node(&g, &k));

    expire(&g_x);
    settle([&mut g_a]);
    assert!(
        !knows_node(&g, &x.zid()),
        "the departed leaf leaves the graph"
    );
    assert!(!has_queryable(&g, "goal/x"), "and its goal goes with it");
    assert_eq!(south_nodes(&g), 2);
}

/// Stale state of a restarted leaf: A carries a stale, higher state of X claiming a gone gateway K, and K
/// itself. With the option G installs neither, so a new X process joining G is served.
#[test]
fn test_leaf_new_process_is_served_despite_a_carried_stale_state() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let x = router();
    let k = ZenohIdProto::rand();
    let gc = g.new_session();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    receive_link_states(
        &g_a,
        vec![
            state(P_LEAF, 1_000, a.zid(), vec![P_G, P_FOREIGN], false),
            state(P_G, 0, g.zid(), vec![], true),
            state(P_FOREIGN, 5, k, vec![P_LEAF, P_OTHER], true),
            state(P_OTHER, 7, x.zid(), vec![P_FOREIGN], false),
        ],
    );
    settle([&mut g_a]);
    assert!(!knows_node(&g, &x.zid()));

    let x2 = restarted(&x);
    let xs = x2.new_session();
    let mut g_x2 = connect_south(&g, &x2);
    let mut all = || settle([&mut g_a, &mut g_x2]);
    all();
    xs.declare_queryable(None, 1, "goal/x2", QueryableInfoType::DEFAULT);
    all();

    assert!(has_queryable(&g, "goal/x2"));
    assert!(has_edge(&g, &g.zid(), &x2.zid()));
    assert!(!knows_node(&x2, &k), "G gave X nothing old to adopt");
    assert_eq!(round_trip(&gc, &xs, 41, "goal/x2", &mut all), (1, 1, 1));
}

/// A leaf's face closes: its node, its bindings and its entities go; a same-process reconnect
/// is served again.
#[test]
fn test_leaf_genuine_close_and_reconnect() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let gc = g.new_session();
    let as_ = a.new_session();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    as_.declare_queryable(None, 1, "q/a", QueryableInfoType::DEFAULT);
    as_.declare_subscriber(None, 2, "k/a");
    as_.declare_token(None, 3, "t/a");
    settle([&mut g_a]);
    assert!(has_queryable(&g, "q/a"));
    assert!(subscriber_sources(&g, "k/a").is_some());
    assert!(token_sources(&g, "t/a").is_some());

    disconnect(&g_a);
    settle([&mut g_a]);
    assert!(!knows_node(&g, &a.zid()));
    assert!(!has_queryable(&g, "q/a"));
    assert!(subscriber_sources(&g, "k/a").is_none());
    assert!(token_sources(&g, "t/a").is_none());
    assert!(south_hat(&g, |hat, _| hat
        .net()
        .get_link_from_zid(&a.zid())
        .is_none()));

    let mut g_a2 = connect_south(&g, &a);
    let mut all = || settle([&mut g_a2]);
    all();
    assert!(has_queryable(&g, "q/a"));
    assert_eq!(round_trip(&gc, &as_, 51, "q/a", &mut all), (1, 1, 1));
}

// --------------------------------------------------------------------------------------------
// Bridge topologies
// --------------------------------------------------------------------------------------------

/// The leaf bridge has its own south router (an inner router) with a session. The inner router's
/// queryable, subscriber and token reach G sourced at the bridge; queries and data both ways.
#[test]
fn test_leaf_bridge_with_its_own_south_router() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let bridge = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .build();
    let inner = router();
    let gc = g.new_session();
    let ss = inner.new_session();
    let mut g_b = connect_south(&g, &bridge);
    let mut b_s = connect_south(&bridge, &inner);
    let mut all = || settle([&mut g_b, &mut b_s]);
    all();

    ss.declare_queryable(None, 1, "inner/q", QueryableInfoType::DEFAULT);
    ss.declare_subscriber(None, 2, "inner/k");
    ss.declare_token(None, 3, "inner/t");
    gc.declare_subscriber(None, 4, "g/k");
    all();

    for sources in [
        queryable_sources(&g, "inner/q"),
        subscriber_sources(&g, "inner/k"),
        token_sources(&g, "inner/t"),
    ] {
        // G lists itself too (its own copy, sourced north): only the bridge comes from south.
        let sources = sources.expect("the inner router's entity reaches G");
        assert!(
            sources.contains(&bridge.zid().to_string()),
            "sourced at the bridge"
        );
        assert!(
            !sources.contains(&inner.zid().to_string()),
            "never at the inner router"
        );
    }
    assert!(!knows_node(&g, &inner.zid()));

    gc.put("inner/k", vec![1]);
    ss.put("g/k", vec![2]);
    all();
    assert_eq!(ss.recorder().pushes().len(), 1);
    assert_eq!(gc.recorder().pushes().len(), 1);
    assert_eq!(round_trip(&gc, &ss, 61, "inner/q", &mut all), (1, 1, 1));
    assert_eq!(observed(counts(&g, &bridge.zid())), LeafCounts::default());
}

/// G — A — C in one south router region (C reached through A: A is a transit router).
fn transit(leaf: bool) -> (bool, (usize, usize, usize), LeafCounts) {
    let g = gateway(leaf);
    let a = router();
    let c = router();
    let gc = g.new_session();
    let cs = c.new_session();
    let mut g_a = connect_south(&g, &a);
    let mut a_c = connect_north(&a, &c);
    let mut all = || settle([&mut g_a, &mut a_c]);
    all();
    cs.declare_queryable(None, 1, "c/q", QueryableInfoType::DEFAULT);
    all();
    let present = has_queryable(&g, "c/q");
    let rt = round_trip(&gc, &cs, 71, "c/q", &mut all);
    (present, rt, counts(&g, &a.zid()))
}

/// A true transit region with the option off: C's entities reach G (today's behaviour).
#[test]
fn test_transit_region_without_the_option() {
    try_init_tracing_subscriber();
    let (present, rt, c) = transit(false);
    assert!(present);
    assert_eq!(rt, (1, 1, 1));
    assert_eq!(c, LeafCounts::default());
}

/// The same topology misclassified as leaves: C's entities are lost at G, and the drop is
/// counted (this is the cost stated in the design, and how it shows).
#[test]
fn test_transit_region_misclassified_as_leaves() {
    try_init_tracing_subscriber();
    let (present, rt, c) = transit(true);
    assert!(!present);
    assert_eq!(rt.0, 0);
    assert!(c.foreign_records > 0);
    assert!(c.foreign_claims > 0);
    assert!(c.foreign_origins > 0);
}

/// A leaf with live faces on two leaf-mode gateways G1 and G2 that share a north mesh with N.
/// Each gateway sees only itself as the leaf's gateway. Pins how many copies of one put from
/// the leaf a subscriber on N receives, with the option and without it.
fn multi_homed(leaf: bool) -> (Option<Vec<ZenohIdProto>>, usize) {
    let g1 = gateway(leaf);
    let g2 = gateway(leaf);
    let n = router();
    let z = router();
    let ns = n.new_session();
    let zs = z.new_session();
    let mut g1_z = connect_south(&g1, &z);
    let mut g2_z = connect_south(&g2, &z);
    let mut g1_n = connect_north(&g1, &n);
    let mut g2_n = connect_north(&g2, &n);
    let mut g1_g2 = connect_north(&g1, &g2);
    let mut all = || settle([&mut g1_z, &mut g2_z, &mut g1_n, &mut g2_n, &mut g1_g2]);
    all();
    ns.declare_subscriber(None, 1, "k");
    all();
    zs.put("k", vec![1]);
    all();
    let gwys = south_hat(&g1, |hat, tables| {
        use crate::net::routing::hat::HatBaseTrait;
        hat.gateways_of(tables, &z.zid())
    });
    (gwys, ns.recorder().pushes().len())
}

#[test]
fn test_multi_homed_leaf_without_the_option() {
    try_init_tracing_subscriber();
    let (gwys, copies) = multi_homed(false);
    println!("MULTIHOMED off gateways_of={gwys:?} copies={copies}");
    assert_eq!(copies, 1);
}

#[test]
fn test_multi_homed_leaf_with_the_option() {
    try_init_tracing_subscriber();
    let (gwys, copies) = multi_homed(true);
    println!("MULTIHOMED on gateways_of={gwys:?} copies={copies}");
    assert_eq!(
        gwys.map(|g| g.len()),
        Some(1),
        "each gateway sees only itself"
    );
    // A multi-homed leaf violates the contract: each gateway forwards its data north, so a
    // subscriber in the mesh gets it twice (measured; without the option, once).
    assert_eq!(copies, 2);
}

// --------------------------------------------------------------------------------------------
// Declaration scope together with leaf mode
// --------------------------------------------------------------------------------------------

/// Scope and leaf mode together: a transit-shaped input from a scoped leaf is projected to a
/// star (no transit face), and the leaf counters keep the evidence.
#[test]
fn test_leaf_with_declaration_scope() {
    try_init_tracing_subscriber();
    const CONF: &str = r#"{
        south: [{
            filters: [{ modes: ["router"] }],
            leaf_routers: true,
            declaration_scope: {
                zid: { radix: 36, skip: 1, length: 19, alphabet: "0123456789ABCDEFGHJKLMNPQRSTUVWXYZ" },
                key_exprs: ["*/svc/**"],
            },
        }],
    }"#;
    let g = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(CONF)
        .build();
    let a = router();
    let c = router();
    let mut g_a = connect_south(&g, &a);
    let mut a_c = connect_north(&a, &c);
    settle([&mut g_a, &mut a_c]);

    assert_eq!(south_nodes(&g), 2, "the projected graph is a star");
    let transit = south_hat(&g, |hat, _| hat.transit_counts());
    assert_eq!(
        transit,
        Default::default(),
        "no transit face in the projected graph"
    );
    let c = counts(&g, &a.zid());
    assert!(
        c.foreign_records > 0 && c.foreign_claims > 0,
        "the evidence is in the counters"
    );
}

// --------------------------------------------------------------------------------------------
// Rejected controls leave no resource; leaf ingress of data and queries; readiness
// --------------------------------------------------------------------------------------------

/// The gateway of `conn` receives, on its face for the router of `conn`, `body` sourced at the
/// router's node `node_id`.
fn receive_declare(conn: &EstablishedConnection, node_id: u16, body: DeclareBody) {
    EstablishedConnection::inject(
        &conn.a2b,
        &Message::Declare(Declare {
            interest_id: None,
            ext_qos: ext::QoSType::DECLARE,
            ext_tstamp: None,
            ext_nodeid: NodeIdType { node_id },
            body,
        }),
    );
}

/// The gateway of `conn` receives, on its face for the router of `conn`, a put on `key`
/// sourced at the router's node `node_id`.
fn receive_put(conn: &EstablishedConnection, node_id: u16, key: &str) {
    use zenoh_protocol::{
        network::Push,
        zenoh::{PushBody, Put},
    };
    EstablishedConnection::inject(
        &conn.a2b,
        &Message::Push(Push {
            wire_expr: key.to_string().into(),
            ext_qos: ext::QoSType::DEFAULT,
            ext_tstamp: None,
            ext_nodeid: NodeIdType { node_id },
            ext_ts_stack: None,
            payload: PushBody::Put(Put::default()),
        }),
    );
}

/// The gateway of `conn` receives, on its face for the router of `conn`, a query `rid` on `key`
/// sourced at the router's node `node_id`.
fn receive_query(conn: &EstablishedConnection, node_id: u16, rid: u32, key: &str) {
    use zenoh_protocol::{
        network::{request::ext::QueryTarget, Request},
        zenoh::{Query, RequestBody},
    };
    EstablishedConnection::inject(
        &conn.a2b,
        &Message::Request(Request {
            id: rid,
            wire_expr: key.to_string().into(),
            ext_qos: ext::QoSType::DEFAULT,
            ext_tstamp: None,
            ext_nodeid: NodeIdType { node_id },
            ext_target: QueryTarget::DEFAULT,
            ext_budget: None,
            ext_timeout: None,
            ext_ts_stack: None,
            payload: RequestBody::Query(Query::default()),
        }),
    );
}

/// Whether `h` has a resource for exactly `key` in its resource tree.
fn resource_exists(h: &Harness, key: &str) -> bool {
    let tables = h.gateway.tables.tables.read().unwrap();
    Resource::get_resource(&tables.data.root_res, key).is_some()
}

/// The keys that the resource `key` of `h` lists as its matches.
fn match_keys(h: &Harness, key: &str) -> Vec<String> {
    let tables = h.gateway.tables.tables.read().unwrap();
    Resource::get_resource(&tables.data.root_res, key)
        .and_then(|r| {
            r.ctx.as_ref().map(|ctx| {
                ctx.matches
                    .iter()
                    .filter_map(|m| m.upgrade())
                    .map(|m| m.expr().to_string())
                    .collect()
            })
        })
        .unwrap_or_default()
}

/// The counts without the echoes of other live leaves, which are expected.
fn observed(c: LeafCounts) -> LeafCounts {
    LeafCounts {
        live_peer_records: 0,
        ..c
    }
}

/// Every subscriber, queryable and token control rejected for its origin (G's id or an unknown
/// node id), on fresh keys, leaves no resource and no match entry, before and after the leaf's
/// face closes; the controls that used to return before the origin check (unknown expression
/// scope, withdrawal of an unknown key) are counted too. A control sourced at the leaf itself
/// is admitted.
#[test]
fn test_leaf_rejected_controls_leave_no_resource() {
    use zenoh_protocol::{
        core::{ExprId, WireExpr},
        network::{
            declare::{DeclareSubscriber, DeclareToken, UndeclareSubscriber, UndeclareToken},
            Mapping,
        },
    };
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let gc = g.new_session();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    gc.declare_subscriber(None, 1, "leak/**");
    settle([&mut g_a]);
    receive_link_states(&g_a, vec![state(P_G, 0, g.zid(), vec![], true)]);
    settle([&mut g_a]);

    let mut keys = vec![];
    let mut controls = 0;
    for (origin, node_id) in [("gw", P_G as u16), ("unknown", P_FOREIGN as u16)] {
        let k = |kind: &str| format!("leak/{origin}/{kind}");
        let we = |key: String| WireExprType {
            wire_expr: key.into(),
        };
        for body in [
            DeclareBody::DeclareSubscriber(DeclareSubscriber {
                id: 41,
                wire_expr: k("sub").into(),
            }),
            DeclareBody::DeclareQueryable(DeclareQueryable {
                id: 42,
                wire_expr: k("qbl").into(),
                ext_info: QueryableInfoType::DEFAULT,
            }),
            DeclareBody::DeclareToken(DeclareToken {
                id: 43,
                wire_expr: k("tok").into(),
            }),
            // A token withdrawal creates its key if unknown.
            DeclareBody::UndeclareToken(UndeclareToken {
                id: 44,
                ext_wire_expr: we(k("untok")),
            }),
            // Withdrawals of unknown keys and an unknown expression scope used to return
            // before the origin check, uncounted.
            DeclareBody::UndeclareSubscriber(UndeclareSubscriber {
                id: 45,
                ext_wire_expr: we(k("unsub")),
            }),
            DeclareBody::UndeclareQueryable(UndeclareQueryable {
                id: 46,
                ext_wire_expr: we(k("unqbl")),
            }),
            DeclareBody::DeclareSubscriber(DeclareSubscriber {
                id: 47,
                wire_expr: WireExpr {
                    scope: 99 as ExprId,
                    suffix: "scoped".into(),
                    mapping: Mapping::Sender,
                },
            }),
        ] {
            receive_declare(&g_a, node_id, body);
            controls += 1;
        }
        keys.extend(["sub", "qbl", "tok", "untok", "unsub", "unqbl"].map(k));
    }
    settle([&mut g_a]);

    let check = |when: &str| {
        for key in &keys {
            assert!(!resource_exists(&g, key), "{when}: no resource for {key}");
        }
        let matches = match_keys(&g, "leak/**");
        assert!(
            matches
                .iter()
                .all(|m| !m.starts_with("leak/gw") && !m.starts_with("leak/unknown")),
            "{when}: no match entry, got {matches:?}"
        );
    };
    check("after the rejection");
    assert_eq!(counts(&g, &a.zid()).foreign_origins, controls);

    // Control: the same declaration sourced at the leaf itself (its node id 0) is admitted.
    receive_declare(
        &g_a,
        0,
        DeclareBody::DeclareSubscriber(zenoh_protocol::network::declare::DeclareSubscriber {
            id: 48,
            wire_expr: "leak/ok/sub".into(),
        }),
    );
    settle([&mut g_a]);
    assert!(resource_exists(&g, "leak/ok/sub"));
    assert!(subscriber_sources(&g, "leak/ok/sub").is_some_and(|s| s.contains(&a.zid().to_string())));

    disconnect(&g_a);
    settle([&mut g_a]);
    check("after the leaf's face closed");
}

/// G — A — C, A misclassified as a leaf, a subscriber and a queryable on N (north of G). C's
/// put and query reach G through A with C's routing context, which G pruned; a put and a query
/// from a leaf sourced at G's id or at an unknown node id likewise. None of them reaches N, each
/// rejected query is closed with a final response, and no debug assertion fires. A put and a
/// query of A itself (the direct leaf) reach N and complete.
#[test]
fn test_leaf_ingress_of_data_and_queries() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let c = router();
    let n = router();
    let ns = n.new_session();
    let as_ = a.new_session();
    let cs = c.new_session();
    let mut g_a = connect_south(&g, &a);
    let mut a_c = connect_north(&a, &c);
    let mut g_n = connect_north(&g, &n);
    settle([&mut g_a, &mut a_c, &mut g_n]);
    ns.declare_subscriber(None, 1, "up/k");
    ns.declare_queryable(None, 2, "up/q", QueryableInfoType::DEFAULT);
    settle([&mut g_a, &mut a_c, &mut g_n]);
    receive_link_states(&g_a, vec![state(P_G, 0, g.zid(), vec![], true)]);
    let mut all = || settle([&mut g_a, &mut a_c, &mut g_n]);
    all();

    // Control: the direct leaf's own put and query.
    as_.put("up/k", vec![1]);
    all();
    assert_eq!(ns.recorder().pushes().len(), 1, "A's put reaches N");
    assert_eq!(
        round_trip(&as_, &ns, 81, "up/q", &mut all),
        (1, 1, 1),
        "A's query reaches N and completes"
    );

    // C, behind A: its routing context is pruned at G.
    let before = (ns.recorder().pushes().len(), ns.recorder().requests().len());
    cs.put("up/k", vec![2]);
    cs.query(82, "up/q".to_string());
    all();
    assert_eq!(
        (ns.recorder().pushes().len(), ns.recorder().requests().len()),
        before,
        "nothing of C reaches N"
    );
    assert_eq!(
        cs.recorder()
            .response_finals()
            .iter()
            .filter(|f| f.rid == 82)
            .count(),
        1,
        "C's query is closed"
    );

    // Forged origins on A's face: G's id and an unknown node id.
    for (rid, node_id) in [(83, P_G as u16), (84, P_FOREIGN as u16)] {
        receive_put(&g_a, node_id, "up/k");
        receive_query(&g_a, node_id, rid, "up/q");
    }
    assert_eq!(
        (ns.recorder().pushes().len(), ns.recorder().requests().len()),
        before,
        "no forged put or query reaches N"
    );
    let finals = g_a.a2b.recorder().response_finals();
    for rid in [83, 84] {
        assert_eq!(
            finals.iter().filter(|f| f.rid == rid).count(),
            1,
            "the rejected query {rid} is closed"
        );
    }
    let c_ = counts(&g, &a.zid());
    assert!(c_.foreign_pushes >= 3, "{c_:?}");
    assert!(c_.foreign_requests >= 3, "{c_:?}");
}

/// The same put and query from C through a correctly configured transit region (option off):
/// they reach N (today's behaviour, unchanged).
#[test]
fn test_transit_ingress_without_the_option() {
    try_init_tracing_subscriber();
    let g = gateway(false);
    let a = router();
    let c = router();
    let n = router();
    let ns = n.new_session();
    let cs = c.new_session();
    let mut g_a = connect_south(&g, &a);
    let mut a_c = connect_north(&a, &c);
    let mut g_n = connect_north(&g, &n);
    let mut all = || settle([&mut g_a, &mut a_c, &mut g_n]);
    all();
    ns.declare_subscriber(None, 1, "up/k");
    ns.declare_queryable(None, 2, "up/q", QueryableInfoType::DEFAULT);
    all();
    cs.put("up/k", vec![2]);
    all();
    assert_eq!(ns.recorder().pushes().len(), 1);
    assert_eq!(round_trip(&cs, &ns, 85, "up/q", &mut all), (1, 1, 1));
}

fn gateway_manual_trees(leaf: bool) -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(if leaf { LEAF_ON } else { LEAF_OFF })
        .manual_tree_computation(true)
        .build()
}

/// A declaration that reaches G before the leaf's first link state (out of order: the
/// production ordering does not produce it, see the design note) cannot be attributed: it is
/// lost with the option exactly as without it. With the option it is counted.
fn declaration_before_link_state(leaf: bool) -> (bool, bool, Option<LeafCounts>) {
    let g = gateway(leaf);
    let a = router();
    let mut g_a = connect_south(&g, &a);
    // A's opening link state is still pending on the connection.
    receive_queryable(&g_a, 0, 1, "early/q", false);
    let lost = !has_queryable(&g, "early/q");
    settle([&mut g_a]);
    let still_lost = !has_queryable(&g, "early/q");
    let c = south_hat(&g, |hat, _| hat.leaf_counts_of(&a.zid()));
    (lost, still_lost, c)
}

#[test]
fn test_leaf_declaration_before_link_state_is_lost_and_counted() {
    try_init_tracing_subscriber();
    let (lost, still_lost, c) = declaration_before_link_state(true);
    assert!(lost && still_lost, "with the option: lost");
    assert_eq!(c.unwrap().foreign_origins, 1, "and counted");
}

/// The same input with the option off is lost too. Release builds only: in debug builds it
/// reaches `debug_assert!(self.owns(ctx.src_face))` in the router hat's `propagate_queryable`,
/// which is the base's own statement that a declaration never precedes the link state that
/// binds its source.
#[test]
#[cfg(not(debug_assertions))]
fn test_declaration_before_link_state_is_lost_without_the_option() {
    try_init_tracing_subscriber();
    let (lost, still_lost, _) = declaration_before_link_state(false);
    assert!(lost && still_lost, "today: lost");
}

/// The leaf's declarations reach G after its link state but before G computed its trees: they
/// are registered at once and propagated (to another leaf and north) by the tree computation
/// that follows (the replay of new children).
#[test]
fn test_leaf_declaration_before_tree_computation_is_replayed() {
    try_init_tracing_subscriber();
    let g = gateway_manual_trees(true);
    let a = router();
    let b = router();
    let n = router();
    let as_ = a.new_session();
    let ns = n.new_session();
    let bs = b.new_session();
    as_.declare_queryable(None, 1, "replay/q", QueryableInfoType::DEFAULT);
    as_.declare_subscriber(None, 2, "replay/k");
    as_.declare_token(None, 3, "replay/t");
    let mut g_a = connect_south(&g, &a);
    let mut g_b = connect_south(&g, &b);
    let mut g_n = connect_north(&g, &n);
    let mut all = || settle([&mut g_a, &mut g_b, &mut g_n]);
    all();
    // Nothing computed on G yet: A's link state and declarations were delivered.
    assert!(
        queryable_sources(&g, "replay/q").is_some_and(|s| s.contains(&a.zid().to_string())),
        "registered at once"
    );
    assert!(!has_queryable(&n, "replay/q"), "not yet propagated");

    g.compute_trees();
    all();
    assert!(has_queryable(&n, "replay/q"), "propagated north");
    assert!(subscriber_sources(&n, "replay/k").is_some());
    assert!(token_sources(&n, "replay/t").is_some());
    assert!(
        has_queryable(&b, "replay/q"),
        "propagated to the other leaf"
    );
    assert_eq!(round_trip(&ns, &as_, 91, "replay/q", &mut all), (1, 1, 1));
    assert_eq!(round_trip(&bs, &as_, 92, "replay/q", &mut all), (1, 1, 1));
}

/// A leaf's face closes and the same process reconnects before G computes its trees: the new
/// face gets the same node index in G's south graph (forced reuse), and after the computation
/// the leaf is served with exactly one source entry.
#[test]
fn test_leaf_same_id_reconnect_reuses_the_node_index() {
    try_init_tracing_subscriber();
    let g = gateway_manual_trees(true);
    let a = router();
    let n = router();
    let as_ = a.new_session();
    let ns = n.new_session();
    as_.declare_queryable(None, 1, "reuse/q", QueryableInfoType::DEFAULT);
    let mut g_a = connect_south(&g, &a);
    let mut g_n = connect_north(&g, &n);
    settle([&mut g_a, &mut g_n]);
    g.compute_trees();
    settle([&mut g_a, &mut g_n]);
    assert!(has_queryable(&n, "reuse/q"));
    let index = south_hat(&g, |hat, _| hat.net().get_idx(&a.zid())).unwrap();

    disconnect(&g_a);
    let mut g_a2 = connect_south(&g, &a);
    settle([&mut g_a, &mut g_a2, &mut g_n]);
    let index2 = south_hat(&g, |hat, _| hat.net().get_idx(&a.zid())).unwrap();
    assert_eq!(index, index2, "the node index is reused");

    g.compute_trees();
    let mut all = || settle([&mut g_a2, &mut g_n]);
    all();
    let sources = queryable_sources(&g, "reuse/q").expect("served again");
    assert_eq!(
        sources
            .iter()
            .filter(|s| **s == a.zid().to_string())
            .count(),
        1,
        "one source entry for A"
    );
    assert!(has_queryable(&n, "reuse/q"));
    assert_eq!(round_trip(&ns, &as_, 93, "reuse/q", &mut all), (1, 1, 1));
}

/// One list gives one psid to two Zenoh IDs (the leaf and another router), in either order,
/// then a compact record uses it: the psid stays unbound, the leaf's record at it is not
/// installed, and the other router is no node, whatever the order.
fn conflicting_psid(leaf_first: bool) -> (Option<ZenohIdProto>, u64, bool) {
    let g = gateway(true);
    let a = router();
    let foreign = ZenohIdProto::rand();
    let mut g_a = connect_south(&g, &a);
    settle([&mut g_a]);
    let sn_before = south_node(&g, &a.zid()).unwrap().0;
    let mut list = vec![
        state(P_OTHER, 1_000, a.zid(), vec![P_G], false),
        state(P_OTHER, 6, foreign, vec![], false),
    ];
    if !leaf_first {
        list.reverse();
    }
    list.push(state(P_G, 0, g.zid(), vec![], true));
    receive_link_states(&g_a, list);
    let mut compact = state(P_OTHER, 1_001, a.zid(), vec![P_G], false);
    compact.zid = None;
    receive_link_states(&g_a, vec![compact]);
    settle([&mut g_a]);
    let sn = south_node(&g, &a.zid()).unwrap().0;
    assert!(sn < 1_000, "sn before {sn_before}, after {sn}");
    (bound(&g, &a.zid(), P_OTHER), sn, knows_node(&g, &foreign))
}

#[test]
fn test_leaf_conflicting_psid_is_unbound_whatever_the_order() {
    try_init_tracing_subscriber();
    for leaf_first in [true, false] {
        let (binding, _, node) = conflicting_psid(leaf_first);
        assert_eq!(binding, None, "leaf_first={leaf_first}");
        assert!(!node, "leaf_first={leaf_first}");
    }
}

/// Two healthy leaves echo each other's states back to G: counted apart, as expected input,
/// not as a contract violation.
#[test]
fn test_leaf_echoes_are_counted_apart() {
    try_init_tracing_subscriber();
    let g = gateway(true);
    let a = router();
    let b = router();
    let mut g_a = connect_south(&g, &a);
    let mut g_b = connect_south(&g, &b);
    settle([&mut g_a, &mut g_b]);
    for leaf in [a.zid(), b.zid()] {
        let c = counts(&g, &leaf);
        assert!(c.live_peer_records > 0, "{c:?}");
        assert_eq!(observed(c), LeafCounts::default(), "{c:?}");
    }
}
