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

//! No expression id toward a face whose link is not one ordered stream, seen from the end that
//! serves it: a router's face for a client over QUIC with one stream per priority (a session that
//! asks for key expressions, such as one of a build without this rule).
//!
//! Nothing orders the streams: a `DeclareKeyExpr`, sent at Control priority, can be read after a
//! message of another priority that uses its id, and a message that uses an id can be read after
//! the id was released and given to another key. The router allocates no id toward such a face,
//! whatever its interests ask for, uses none the face declared, and sends full keys.
//!
//! ```text
//!   svc ── C ══ cli ┄┄> rx ── E ── app
//! ```
//!
//! `C` is the router under test; `cli` is its face for the client. What `C` sends to `cli` is
//! recorded, then delivered to a face `rx` of a second router `E` stream by stream, the lowest
//! priority first: the order a starved Control stream can produce.

use std::sync::{atomic::Ordering, Arc};

use arc_swap::ArcSwapOption;
use zenoh_buffers::buffer::SplitBuffer;
use zenoh_link::{Link, LinkAuthId};
use zenoh_protocol::{
    core::{
        Bound, CongestionControl, ExprId, Priority, Region, WhatAmI, WireExpr, ZenohIdProto,
        EMPTY_EXPR_ID,
    },
    network::{
        declare::queryable::ext::QueryableInfoType,
        ext,
        interest::{InterestMode, InterestOptions},
        DeclareBody, Mapping, Push,
    },
    zenoh::{PushBody, Put},
};

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, Message, MockFace,
};
use zenoh_transport::unicast::test_helpers::{
    mock_transport_unicast_with, MockTransportUnicastInner,
};

use crate::net::primitives::{DeMux, Primitives};

const CLIENTS: Region = Region::South {
    id: 0,
    mode: WhatAmI::Client,
};

const KEY: &str = "demo/down/k1";

fn priority(msg: &Message) -> Priority {
    match msg {
        Message::Push(m) => m.ext_qos.get_priority(),
        Message::Declare(m) => m.ext_qos.get_priority(),
        Message::Request(m) => m.ext_qos.get_priority(),
        Message::Response(m) => m.ext_qos.get_priority(),
        Message::ResponseFinal(m) => m.ext_qos.get_priority(),
        Message::Interest(m) => m.ext_qos.get_priority(),
        Message::Oam(_) => Priority::Control,
    }
}

/// The key expression of a message, if it has one.
fn wire_expr(msg: &Message) -> Option<&WireExpr<'static>> {
    match msg {
        Message::Push(m) => Some(&m.wire_expr),
        Message::Request(m) => Some(&m.wire_expr),
        Message::Response(m) => Some(&m.wire_expr),
        Message::Interest(m) => m.wire_expr.as_ref(),
        Message::Declare(m) => match &m.body {
            DeclareBody::DeclareSubscriber(b) => Some(&b.wire_expr),
            DeclareBody::DeclareQueryable(b) => Some(&b.wire_expr),
            DeclareBody::DeclareToken(b) => Some(&b.wire_expr),
            _ => None,
        },
        Message::ResponseFinal(_) | Message::Oam(_) => None,
    }
}

fn declared(msg: &Message) -> Option<ExprId> {
    match msg {
        Message::Declare(d) => match &d.body {
            DeclareBody::DeclareKeyExpr(k) => Some(k.id),
            _ => None,
        },
        _ => None,
    }
}

/// No `DeclareKeyExpr`, and every key expression is a full key.
fn assert_full_keys_only(msgs: &[Message]) {
    assert!(
        msgs.iter().all(|m| declared(m).is_none()),
        "an id was declared: {msgs:?}"
    );
    let keys: Vec<_> = msgs.iter().filter_map(wire_expr).collect();
    assert!(
        !keys.is_empty(),
        "no key expression sent: the test proves nothing"
    );
    assert!(
        keys.iter().all(|k| k.scope == EMPTY_EXPR_ID),
        "an id was used: {keys:?}"
    );
}

/// Delivers `msgs` to `to` one stream after the other, Background first and Control last; each
/// stream in order.
fn deliver_lowest_stream_first(to: &MockFace, msgs: &[Message]) {
    for p in (0..Priority::NUM as u8).rev() {
        for msg in msgs.iter().filter(|m| priority(m) as u8 == p) {
            EstablishedConnection::inject(to, msg);
        }
    }
}

fn payloads(session: &MockFace) -> Vec<u8> {
    let mut got: Vec<u8> = session
        .recorder()
        .pushes()
        .into_iter()
        .filter_map(|p| match p.payload {
            PushBody::Put(put) => put.payload.contiguous().first().copied(),
            _ => None,
        })
        .collect();
    got.sort();
    got
}

fn put_at(session: &MockFace, key: impl Into<WireExpr<'static>>, payload: u8, priority: Priority) {
    session.face.send_push(
        &mut Push {
            wire_expr: key.into(),
            ext_qos: ext::QoSType::new(priority, CongestionControl::Drop, false),
            ext_tstamp: None,
            ext_nodeid: ext::NodeIdType::DEFAULT,
            ext_ts_stack: None,
            payload: PushBody::Put(Put {
                payload: vec![payload].into(),
                ..Default::default()
            }),
        },
        zenoh_protocol::core::Reliability::BestEffort,
    );
}

struct Down {
    _cloud: Harness,
    /// The cloud's face for the client.
    cli: MockFace,
    /// A session of the cloud.
    svc: MockFace,
    _edge: Harness,
    /// The edge router's face for the cloud.
    rx: MockFace,
    /// A session of the edge router.
    app: MockFace,
}

impl Down {
    /// A client that asks for key expressions (such as one of a build
    /// without this rule), over a link with one stream per priority if `priority_streams`.
    fn new(priority_streams: bool) -> Self {
        try_init_tracing_subscriber();
        let cloud = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([CLIENTS, Region::Local])
            .build();
        let cli = cloud.new_face(
            FaceDef::default()
                .mode(WhatAmI::Client)
                .region(CLIENTS)
                .priority_streams(priority_streams),
        );
        cli.interest(
            1,
            InterestMode::CurrentFuture,
            InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS + InterestOptions::QUERYABLES,
            "demo/**",
        );
        cli.declare_subscriber(None, 1, "demo/down/**");
        cli.declare_queryable(None, 2, "demo/down/**", QueryableInfoType::DEFAULT);
        let svc = cloud.new_session();

        let edge = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::default_south(WhatAmI::Client), Region::Local])
            .build();
        let rx = edge.new_face(
            FaceDef::default()
                .mode(WhatAmI::Client)
                .region(Region::default_south(WhatAmI::Client)),
        );
        let app = edge.new_session();
        app.declare_subscriber(None, 1, "demo/**");
        app.declare_queryable(None, 2, "demo/**", QueryableInfoType::DEFAULT);
        cli.recorder().clear();
        Down {
            _cloud: cloud,
            cli,
            svc,
            _edge: edge,
            rx,
            app,
        }
    }

    /// The shape of the action client: a subscriber on the key, then at once a put and a query
    /// on it, and puts at other priorities.
    fn declare_then_use(&self) {
        self.svc.declare_subscriber(None, 1, KEY);
        self.svc.put(KEY, vec![7]);
        self.svc.query(5, KEY);
        put_at(&self.svc, KEY, 8, Priority::Background);
        put_at(&self.svc, KEY, 9, Priority::RealTime);
    }

    fn sent(&self) -> Vec<Message> {
        self.cli.recorder().with_messages(|m| m.to_vec())
    }
}

#[test]
fn should_send_full_keys_to_a_client_with_priority_streams_that_asks_for_key_expressions() {
    let down = Down::new(true);
    assert!(down.cli.face.state.no_key_ids);
    down.declare_then_use();
    let sent = down.sent();

    assert_full_keys_only(&sent);
    assert_eq!(down.cli.recorder().pushes().len(), 3);
    assert_eq!(down.cli.recorder().requests().len(), 1);
}

#[test]
fn should_deliver_the_first_uses_whatever_order_the_streams_are_read_in() {
    let down = Down::new(true);
    down.declare_then_use();
    deliver_lowest_stream_first(&down.rx, &down.sent());

    assert_eq!(payloads(&down.app), vec![7, 8, 9]);
    assert_eq!(down.app.recorder().requests().len(), 1);
}

/// Control: toward the same client over one ordered stream the router declares an id and uses
/// it at once, and the same exchange read in the multistream order loses every first use.
#[test]
fn control_an_ordered_link_keeps_ids_and_would_lose_the_first_uses_if_read_out_of_order() {
    let down = Down::new(false);
    assert!(!down.cli.face.state.no_key_ids);
    down.declare_then_use();
    let sent = down.sent();
    let id = sent
        .iter()
        .find_map(declared)
        .expect("an id should have been declared");
    assert!(down
        .cli
        .recorder()
        .pushes()
        .iter()
        .all(|p| p.wire_expr.scope == id));
    deliver_lowest_stream_first(&down.rx, &sent);

    assert_eq!(payloads(&down.app), Vec::<u8>::new());
    assert!(down.app.recorder().requests().is_empty());
}

/// An id the client declared could be released and given to another key while a message that
/// uses it waits on a starved stream: the router does not use it either.
#[test]
fn should_not_use_the_ids_of_a_client_with_priority_streams() {
    let down = Down::new(true);
    down.cli.declare_keyexpr(None, 5, "demo/down");
    down.svc.declare_subscriber(None, 1, KEY);
    down.svc.put(KEY, vec![7]);
    down.svc.query(5, KEY);

    let push = &down.cli.recorder().pushes()[0];
    assert_eq!(
        (push.wire_expr.scope, push.wire_expr.suffix.as_ref()),
        (EMPTY_EXPR_ID, KEY)
    );
    let request = &down.cli.recorder().requests()[0];
    assert_eq!(request.wire_expr.scope, EMPTY_EXPR_ID);
}

/// Control: over one ordered stream the router uses ids toward the same client (its own, which
/// the client asked for, on the deepest key).
#[test]
fn control_should_use_ids_toward_a_client_on_an_ordered_link() {
    let down = Down::new(false);
    down.cli.declare_keyexpr(None, 5, "demo/down");
    down.svc.declare_subscriber(None, 1, KEY);
    down.svc.put(KEY, vec![7]);

    let push = &down.cli.recorder().pushes()[0];
    assert_ne!(push.wire_expr.scope, EMPTY_EXPR_ID);
}

/// What the router cannot fix: a client of a build without the rule still declares an id and
/// uses it at once at another priority. If its data is read before its `DeclareKeyExpr`, the
/// router drops it; read in order, it is delivered.
#[test]
fn limit_a_client_without_the_rule_still_loses_data_read_before_its_declaration() {
    let down = Down::new(true);
    let up = down._cloud.new_session();
    up.declare_subscriber(None, 1, "demo/up/**");

    // read before the declaration: dropped
    put_at(
        &down.cli,
        WireExpr {
            scope: 9,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
        1,
        Priority::Data,
    );
    down.cli.declare_keyexpr(None, 9, "demo/up/k");
    // read after it: delivered
    put_at(
        &down.cli,
        WireExpr {
            scope: 9,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
        2,
        Priority::Data,
    );
    assert_eq!(payloads(&up), vec![2]);
}

const ROUTERS: Region = Region::South {
    id: 0,
    mode: WhatAmI::Router,
};

/// A second router under the router, both ends with the rule, over a link with one stream
/// per priority if `priority_streams`: the router's face for the edge, and the edge's for it.
fn router_pair(priority_streams: bool) -> (Harness, Harness, EstablishedConnection) {
    try_init_tracing_subscriber();
    let cloud = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([ROUTERS, Region::Local])
        .build();
    let edge = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build();
    let conn = Connection {
        a: &cloud,
        a2b: FaceDef::default()
            .mode(WhatAmI::Router)
            .region(ROUTERS)
            .priority_streams(priority_streams),
        b: &edge,
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South)
            .priority_streams(priority_streams),
    }
    .establish();
    (cloud, edge, conn)
}

#[test]
fn should_carry_full_keys_both_ways_with_a_second_router_over_priority_streams() {
    let (cloud, edge, mut conn) = router_pair(true);
    assert!(conn.a2b.face.state.no_key_ids);
    assert!(conn.b2a.face.state.no_key_ids);
    let app = edge.new_session();
    app.declare_subscriber(None, 1, "demo/down/**");
    let svc = cloud.new_session();
    svc.declare_subscriber(None, 1, "demo/up/**");
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    svc.declare_subscriber(None, 2, KEY);
    svc.put(KEY, vec![7]);
    put_at(&svc, KEY, 8, Priority::Background);
    put_at(&svc, KEY, 9, Priority::RealTime);
    app.declare_subscriber(None, 2, "demo/up/k");
    app.put("demo/up/k", vec![1]);
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    let down: Vec<Message> = conn.a2b.recorder().with_messages(|m| m.to_vec());
    let up: Vec<Message> = conn.b2a.recorder().with_messages(|m| m.to_vec());
    assert_full_keys_only(&down);
    assert_full_keys_only(&up);
    assert_eq!(payloads(&app), vec![7, 8, 9]);
    assert_eq!(payloads(&svc), vec![1]);
}

/// Control: over one ordered stream the edge declares ids to the router and uses them at the
/// wire (the router allocates none toward a south router that asks for no key expressions, with
/// or without the rule).
#[test]
fn control_a_second_router_on_an_ordered_link_keeps_ids() {
    let (cloud, edge, mut conn) = router_pair(false);
    assert!(!conn.a2b.face.state.no_key_ids);
    assert!(!conn.b2a.face.state.no_key_ids);
    let app = edge.new_session();
    app.declare_subscriber(None, 1, "demo/down/**");
    let svc = cloud.new_session();
    svc.declare_subscriber(None, 1, "demo/up/**");
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    svc.declare_subscriber(None, 2, KEY);
    svc.put(KEY, vec![7]);
    app.declare_subscriber(None, 2, "demo/up/k");
    app.put("demo/up/k", vec![1]);
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    let sent: Vec<Message> = conn.b2a.recorder().with_messages(|m| m.to_vec());
    assert!(
        sent.iter().any(|m| declared(m).is_some()),
        "no DeclareKeyExpr"
    );
    let pushes = conn.b2a.recorder().pushes();
    assert!(!pushes.is_empty(), "no push");
    assert!(
        pushes.iter().all(|p| p.wire_expr.scope != EMPTY_EXPR_ID),
        "a push without an id: {pushes:?}"
    );
    assert_eq!(payloads(&app), vec![7]);
    assert_eq!(payloads(&svc), vec![1]);
}

/// An application: a client-mode node (its sessions' interests are forwarded to its router)
/// under the router, over a link with one stream per priority if `priority_streams`.
fn app_client(priority_streams: bool) -> (Harness, Harness, EstablishedConnection) {
    try_init_tracing_subscriber();
    let cloud = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([CLIENTS, Region::Local])
        .build();
    let app = HarnessBuilder::new()
        .mode(WhatAmI::Client)
        .subregions([Region::Local])
        .start_runtime(false)
        .build();
    let conn = Connection {
        a: &cloud,
        a2b: FaceDef::default()
            .mode(WhatAmI::Client)
            .region(CLIENTS)
            .priority_streams(priority_streams),
        b: &app,
        b2a: FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South)
            .priority_streams(priority_streams),
    }
    .establish();
    (cloud, app, conn)
}

/// The non-final interests `face` sent, with their key expressions as on the wire.
fn interests_sent(face: &MockFace) -> Vec<(InterestMode, InterestOptions, WireExpr<'static>)> {
    face.recorder()
        .interests()
        .into_iter()
        .filter(|i| i.mode != InterestMode::Final)
        .map(|i| {
            (
                i.mode,
                i.options,
                i.wire_expr.expect("an interest with a key"),
            )
        })
        .collect()
}

/// The interest ids of the `DeclareFinal`s `session` received.
fn finals(session: &MockFace) -> Vec<Option<u32>> {
    session.recorder().with_messages(|m| {
        m.iter()
            .filter_map(|m| match m {
                Message::Declare(d) if matches!(d.body, DeclareBody::DeclareFinal(_)) => {
                    Some(d.interest_id)
                }
                _ => None,
            })
            .collect()
    })
}

fn subscribed(session: &MockFace, key: &str) -> bool {
    session
        .recorder()
        .subscribers()
        .iter()
        .any(|s| s.wire_expr.suffix == key)
}

/// A session interest forwarded over the face keeps its mode and selector and no longer asks
/// for key expressions; it is answered, and later declarations reach the session, with full
/// keys only.
#[test]
fn should_forward_an_interest_without_asking_for_key_expressions_over_priority_streams() {
    let (cloud, app, mut conn) = app_client(true);
    assert!(conn.b2a.face.state.no_key_ids);
    let svc = cloud.new_session();
    svc.declare_subscriber(None, 1, "demo/m/s");
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    let session = app.new_session();
    session.interest(
        7,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS,
        "demo/m/**",
    );
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    let up = interests_sent(&conn.b2a);
    assert_eq!(up.len(), 1, "{up:?}");
    let (mode, options, wire_expr) = up[0].clone();
    assert_eq!(mode, InterestMode::CurrentFuture);
    assert_eq!(
        (wire_expr.scope, wire_expr.suffix.as_ref()),
        (EMPTY_EXPR_ID, "demo/m/**")
    );
    assert!(options.subscribers(), "{options}");
    assert!(!options.keyexprs(), "{options}");
    assert!(subscribed(&session, "demo/m/s"), "not answered");
    assert_eq!(finals(&session), [Some(7)]);

    svc.declare_subscriber(None, 2, "demo/m/t");
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);
    assert!(subscribed(&session, "demo/m/t"));
    assert_full_keys_only(&conn.a2b.recorder().with_messages(|m| m.to_vec()));
}

/// Control: over one ordered stream the interest keeps asking for key expressions and carries
/// the client's id, and the router declares ids to the client.
#[test]
fn control_an_interest_over_an_ordered_link_asks_for_key_expressions() {
    let (cloud, app, mut conn) = app_client(false);
    let svc = cloud.new_session();
    svc.declare_subscriber(None, 1, "demo/m/s");
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);
    let session = app.new_session();
    session.interest(
        7,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS,
        "demo/m/**",
    );
    EstablishedConnection::bi_fwd_many_unbounded([&mut conn]);

    let up = interests_sent(&conn.b2a);
    assert_eq!(up.len(), 1, "{up:?}");
    assert!(up[0].1.keyexprs() && up[0].1.subscribers(), "{}", up[0].1);
    // the client declared an id for the selector and uses it at the wire
    assert_ne!(up[0].2.scope, EMPTY_EXPR_ID, "{:?}", up[0].2);
    assert!(subscribed(&session, "demo/m/s"));
    let down: Vec<Message> = conn.a2b.recorder().with_messages(|m| m.to_vec());
    assert!(
        down.iter().any(|m| declared(m).is_some()),
        "no DeclareKeyExpr"
    );
}

fn some_link() -> Link {
    Link {
        src: "tcp/127.0.0.1:7447".parse().unwrap(),
        dst: "tcp/127.0.0.1:7448".parse().unwrap(),
        group: None,
        mtu: 1024,
        is_streamed: true,
        interfaces: vec![],
        auth_identifier: LinkAuthId::Tcp,
        priorities: None,
        reliability: None,
    }
}

/// The face's link handler (`DeMux`) over a transport that now reads as not one ordered stream,
/// and the mock behind that transport's handle, which is weak.
fn unordered_demux(
    cloud: &Harness,
    face: &MockFace,
    peer: ZenohIdProto,
) -> (DeMux, Arc<MockTransportUnicastInner>) {
    let (transport, inner) =
        mock_transport_unicast_with(peer, WhatAmI::Client, true, Arc::new(|_| {}));
    let demux = DeMux::new(
        (*face.face).clone(),
        Some(transport),
        Arc::new(ArcSwapOption::empty()),
        cloud.zid(),
    );
    (demux, inner)
}

/// A link change is reported once per face that uses ids, naming the peer, and never for the
/// transport's first link, even when the transport then reads as not ordered (a first link that
/// already failed, a busy LowLatency lock).
#[test]
fn should_report_a_link_change_once_after_the_first_link_and_name_the_peer() {
    let cloud = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([CLIENTS, Region::Local])
        .build();
    let peer = ZenohIdProto::try_from([0x0b]).unwrap();
    let face = cloud.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(CLIENTS)
            .zid(peer),
    );
    assert!(!face.face.state.no_key_ids);
    let (demux, _mock) = unordered_demux(&cloud, &face, peer);

    assert_eq!(demux.link_set_warning(&some_link()), None, "the first link");
    assert!(!face.face.state.link_set_changed.load(Ordering::Relaxed));

    let warning = demux
        .link_set_warning(&some_link())
        .expect("a link after the first");
    assert!(warning.contains(&peer.to_string()), "{warning}");
    assert!(!warning.contains(&cloud.zid().to_string()), "{warning}");
    assert!(face.face.state.link_set_changed.load(Ordering::Relaxed));
    assert_eq!(demux.link_set_warning(&some_link()), None, "once per face");
    assert!(!face.face.state.no_key_ids, "nothing else changes");
}

/// Control: a face that uses no ids reports nothing.
#[test]
fn control_a_face_without_ids_reports_no_link_change() {
    let cloud = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([CLIENTS, Region::Local])
        .build();
    let peer = ZenohIdProto::try_from([0x0c]).unwrap();
    let face = cloud.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(CLIENTS)
            .zid(peer)
            .priority_streams(true),
    );
    assert!(face.face.state.no_key_ids);
    let (demux, _mock) = unordered_demux(&cloud, &face, peer);
    assert_eq!(demux.link_set_warning(&some_link()), None);
    assert_eq!(demux.link_set_warning(&some_link()), None);
}
