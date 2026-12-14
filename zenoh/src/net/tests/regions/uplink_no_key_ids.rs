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

//! No expression id on a link that is not one ordered stream, here the uplink of a bridge over
//! QUIC with one stream per priority (multistream).
//!
//! There a `DeclareKeyExpr`, sent at Control priority, can be read after a Push or a Request that
//! uses its id, which the receiver then drops. Each end declares and uses no id toward the other,
//! and its interests do not ask for key expressions: both directions carry full keys. Here both
//! ends carry the rule; `no_ids_unordered.rs` covers an end that does not.
//!
//! ```text
//!   svc ── C          C: the cloud router (a south face for the bridge, no key interests)
//!          |          uplink: leaf (the bridge is a client face of C) or router
//!          B          B: the bridge, south of C
//!          |          tether: an ordered link
//!          S          S: its south router
//!          |
//!         app
//! ```
//!
//! Messages are delivered as decoded messages through each face's `DeMux`. An uplink with one
//! stream per priority is modelled as two lanes, each in order: Control (declarations and
//! interests) and data (everything else).

use zenoh_buffers::buffer::SplitBuffer;
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, WireExpr},
    network::{
        declare::queryable::ext::QueryableInfoType,
        ext,
        interest::{InterestId, InterestMode, InterestOptions},
        response, DeclareBody, RequestId, Response, ResponseFinal,
    },
    zenoh::{PushBody, Put, Reply, ResponseBody},
};

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, Message, MockFace,
};
use crate::net::primitives::Primitives;

/// On a bridge: the subregion of its south router.
const SOUTH_ROUTER: Region = Region::South {
    id: 0,
    mode: WhatAmI::Router,
};
/// On the cloud router: the subregion of client remotes, leaf bridges among them.
const CLIENTS: Region = Region::South {
    id: 0,
    mode: WhatAmI::Client,
};
/// On the cloud router: the subregion of the bridges that are routers of its north.
const ROUTER_BRIDGES: Region = Region::South {
    id: 1,
    mode: WhatAmI::Router,
};

#[derive(Clone, Copy, PartialEq, Debug)]
enum Uplink {
    Leaf,
    Router,
}

/// The configured interests of a leaf bridge, as on a robot: everything of `robot1` and the
/// liveliness of the cloud's services.
const LEAF_GATEWAY: &str = r#"{
    north: {
        mode: "client",
        uplinks: [{ link_protocols: ["quic"] }],
        interests: [
            { key_expr: "robot1/**", subscribers: true, queryables: true },
            { key_expr: "robot1/aorta/*/srv/cloud/**", tokens: true },
        ],
    },
    south: [{ filters: [{ modes: ["router"] }] }],
}"#;

const ROUTER_GATEWAY: &str = r#"{ south: [{ filters: [{ modes: ["router"] }] }] }"#;

/// An access control on the bridge, with the subjects of a robot's: its cloud link by protocol
/// (QUIC) and its tether (TCP). It denies puts and queries under `robot1/deny`.
const BRIDGE_ACL: &str = r#"{
    enabled: true,
    default_permission: "allow",
    rules: [{
        id: "deny_robot1_deny",
        permission: "deny",
        flows: ["ingress", "egress"],
        messages: ["put", "query"],
        key_exprs: ["robot1/deny/**"],
    }],
    subjects: [
        { id: "cloud_link", link_protocols: ["quic"] },
        { id: "tether", link_protocols: ["tcp"] },
    ],
    policies: [{ rules: ["deny_robot1_deny"], subjects: ["cloud_link", "tether"] }],
}"#;

struct Site {
    uplink: Uplink,
    priority_streams: bool,
    cloud: Harness,
    bridge: Harness,
    _south: Harness,
    up: EstablishedConnection,
    tether: EstablishedConnection,
    /// A client session of the south router.
    app: MockFace,
    /// A session of the cloud router.
    svc: MockFace,
}

impl Site {
    fn new(uplink: Uplink, priority_streams: bool) -> Self {
        Self::build(uplink, priority_streams, false)
    }

    fn build(uplink: Uplink, priority_streams: bool, with_acl: bool) -> Self {
        try_init_tracing_subscriber();
        let cloud = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([CLIENTS, ROUTER_BRIDGES, Region::Local])
            .build();
        let south = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::default_south(WhatAmI::Client), Region::Local])
            .build();
        let mut bridge = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([SOUTH_ROUTER, Region::Local])
            .gateway(match uplink {
                Uplink::Leaf => LEAF_GATEWAY,
                Uplink::Router => ROUTER_GATEWAY,
            });
        if with_acl {
            bridge = bridge.config("access_control", BRIDGE_ACL);
        }
        let bridge = bridge.build();
        let up = Self::uplink(&bridge, &cloud, uplink, priority_streams);
        let tether = Connection {
            a: &bridge,
            a2b: FaceDef::default()
                .mode(WhatAmI::Router)
                .region(SOUTH_ROUTER),
            b: &south,
            b2a: FaceDef::default()
                .mode(WhatAmI::Router)
                .remote_bound(Bound::South),
        }
        .establish();
        let app = south.new_face(
            FaceDef::default()
                .mode(WhatAmI::Client)
                .region(Region::default_south(WhatAmI::Client)),
        );
        let svc = cloud.new_session();
        let mut site = Site {
            uplink,
            priority_streams,
            cloud,
            bridge,
            _south: south,
            up,
            tether,
            app,
            svc,
        };
        site.settle();
        site
    }

    fn uplink(
        bridge: &Harness,
        cloud: &Harness,
        uplink: Uplink,
        priority_streams: bool,
    ) -> EstablishedConnection {
        // the cloud router sees a leaf bridge as a client, and a router bridge as a router of
        // its south
        let cloud_side = match uplink {
            Uplink::Leaf => FaceDef::default().mode(WhatAmI::Client).region(CLIENTS),
            Uplink::Router => FaceDef::default()
                .mode(WhatAmI::Router)
                .region(ROUTER_BRIDGES),
        };
        Connection {
            a: bridge,
            a2b: FaceDef::default()
                .mode(WhatAmI::Router)
                .remote_bound(Bound::South)
                .priority_streams(priority_streams),
            b: cloud,
            b2a: cloud_side.priority_streams(priority_streams),
        }
        .establish()
    }

    /// Closes the uplink and opens a new one: a new transport, hence new faces on both ends.
    fn reconnect(&mut self) {
        self.up.disconnect();
        self.settle();
        self.up = Self::uplink(
            &self.bridge,
            &self.cloud,
            self.uplink,
            self.priority_streams,
        );
        self.settle();
    }

    /// Forwards everything, in order, until nothing is pending.
    fn settle(&mut self) {
        loop {
            let mut moved = false;
            for conn in [&mut self.up, &mut self.tether] {
                while conn.fwd1().is_some() {
                    moved = true;
                }
                while conn.rev_fwd1().is_some() {
                    moved = true;
                }
            }
            if !moved {
                break;
            }
        }
    }

    /// Forwards what is pending on the tether, in order.
    fn settle_tether(&mut self) {
        while self.tether.fwd1().is_some() || self.tether.rev_fwd1().is_some() {}
    }

    /// Entities on both ends, made at the start of a scenario.
    fn declare_both_ends(&mut self) {
        self.svc.declare_subscriber(None, 1, "robot1/up/**");
        self.svc
            .declare_queryable(None, 2, "robot1/up/q", QueryableInfoType::DEFAULT);
        self.svc
            .declare_token(None, 3, "robot1/aorta/default/srv/cloud/svc");
        self.app.declare_subscriber(None, 1, "robot1/down/s");
        self.app
            .declare_queryable(None, 2, "robot1/down/q", QueryableInfoType::DEFAULT);
        self.app
            .declare_token(None, 3, "robot1/aorta/default/sys/alive/app");
        self.settle();
    }

    /// Data both ways: a put and a query from each end.
    fn exchange(&mut self) {
        self.app.put("robot1/up/x", vec![1]);
        self.app.query(10, "robot1/up/q");
        self.svc.put("robot1/down/s", vec![2]);
        self.svc.query(11, "robot1/down/q");
        self.settle();
    }
}

fn is_control(msg: &Message) -> bool {
    matches!(msg, Message::Declare(_) | Message::Interest(_))
}

/// What is pending from the bridge to the cloud (`up`) or from the cloud to the bridge.
fn take_pending(conn: &mut EstablishedConnection, up: bool) -> Vec<Message> {
    if up {
        let pending = conn
            .a2b
            .recorder()
            .with_messages(|msgs| msgs[conn.nfwd..].to_vec());
        conn.nfwd += pending.len();
        pending
    } else {
        let pending = conn
            .b2a
            .recorder()
            .with_messages(|msgs| msgs[conn.rev_nfwd..].to_vec());
        conn.rev_nfwd += pending.len();
        pending
    }
}

/// Delivers `pending` to `to` as two lanes, each in order, can: the Control lane, from its
/// message at index `hold_from` on, after all the pending data.
fn deliver_lanes(to: &MockFace, pending: Vec<Message>, hold_from: usize) {
    let (mut out, mut held) = (vec![], vec![]);
    for (i, msg) in pending.into_iter().enumerate() {
        if i >= hold_from && is_control(&msg) {
            held.push(msg);
        } else {
            out.push(msg);
        }
    }
    out.extend(held);
    for msg in &out {
        EstablishedConnection::inject(to, msg);
    }
}

/// Every wire expression a face was sent, with what carried it, and the ids declared to it.
#[derive(Default)]
struct Sent {
    exprs: Vec<(&'static str, WireExpr<'static>)>,
    declared_ids: Vec<ExprId>,
    /// Non-Final interests: id, mode, options and key.
    interests: Vec<(InterestId, InterestMode, InterestOptions, Option<String>)>,
    declare_finals: Vec<Option<InterestId>>,
    response_finals: usize,
}

fn sent(face: &MockFace) -> Sent {
    let mut s = Sent::default();
    face.recorder().with_messages(|msgs| {
        for msg in msgs {
            match msg {
                Message::Declare(d) => match &d.body {
                    DeclareBody::DeclareKeyExpr(k) => s.declared_ids.push(k.id),
                    DeclareBody::DeclareSubscriber(b) => {
                        s.exprs.push(("declare_subscriber", b.wire_expr.clone()))
                    }
                    DeclareBody::DeclareQueryable(b) => {
                        s.exprs.push(("declare_queryable", b.wire_expr.clone()))
                    }
                    DeclareBody::DeclareToken(b) => {
                        s.exprs.push(("declare_token", b.wire_expr.clone()))
                    }
                    DeclareBody::UndeclareSubscriber(b) => s
                        .exprs
                        .push(("undeclare_subscriber", b.ext_wire_expr.wire_expr.clone())),
                    DeclareBody::UndeclareQueryable(b) => s
                        .exprs
                        .push(("undeclare_queryable", b.ext_wire_expr.wire_expr.clone())),
                    DeclareBody::UndeclareToken(b) => s
                        .exprs
                        .push(("undeclare_token", b.ext_wire_expr.wire_expr.clone())),
                    DeclareBody::DeclareFinal(_) => s.declare_finals.push(d.interest_id),
                    _ => {}
                },
                Message::Push(p) => s.exprs.push(("push", p.wire_expr.clone())),
                Message::Request(r) => s.exprs.push(("request", r.wire_expr.clone())),
                Message::Response(r) => s.exprs.push(("response", r.wire_expr.clone())),
                Message::ResponseFinal(_) => s.response_finals += 1,
                Message::Interest(i) => {
                    if let Some(w) = &i.wire_expr {
                        s.exprs.push(("interest", w.clone()));
                    }
                    if i.mode != InterestMode::Final {
                        s.interests.push((
                            i.id,
                            i.mode,
                            i.options,
                            i.wire_expr.as_ref().map(|w| w.suffix.to_string()),
                        ));
                    }
                }
                Message::Oam(_) => {}
            }
        }
    });
    s
}

/// The full keys of the messages of kind `what` in `sent`.
fn keys(sent: &Sent, what: &str) -> Vec<String> {
    sent.exprs
        .iter()
        .filter(|(kind, _)| *kind == what)
        .map(|(_, w)| {
            assert_eq!(w.scope, 0, "{what} with an id: {w:?}");
            w.suffix.to_string()
        })
        .collect()
}

fn payloads(session: &MockFace) -> Vec<u8> {
    session
        .recorder()
        .pushes()
        .into_iter()
        .filter_map(|p| match p.payload {
            PushBody::Put(put) => put.payload.contiguous().first().copied(),
            _ => None,
        })
        .collect()
}

fn request_ids(session: &MockFace) -> Vec<RequestId> {
    session
        .recorder()
        .requests()
        .into_iter()
        .map(|r| r.id)
        .collect()
}

/// The interest ids of the `DeclareFinal`s `face` received.
fn finals(face: &MockFace) -> Vec<Option<InterestId>> {
    sent(face).declare_finals
}

fn subscribed(face: &MockFace, key: &str) -> bool {
    face.recorder()
        .subscribers()
        .iter()
        .any(|s| s.wire_expr.suffix == key)
}

fn tokens(face: &MockFace) -> Vec<String> {
    face.recorder()
        .tokens()
        .into_iter()
        .map(|t| t.wire_expr.suffix.to_string())
        .collect()
}

fn reply(responder: &MockFace, rid: RequestId, key: &str) {
    responder.face.send_response(&mut Response {
        rid,
        wire_expr: key.to_string().into(),
        payload: ResponseBody::Reply(Reply {
            consolidation: Default::default(),
            ext_unknown: vec![],
            payload: PushBody::Put(Put::default()),
        }),
        ext_qos: response::ext::QoSType::DEFAULT,
        ext_tstamp: None,
        ext_respid: None,
        ext_ts_stack: None,
    });
    responder.face.send_response_final(&mut ResponseFinal {
        rid,
        ext_qos: ext::QoSType::DEFAULT,
        ext_tstamp: None,
    });
}

/// Neither end declares an id to the other, every message carries a full key, and the bridge's
/// interests do not ask for key expressions.
fn assert_no_key_ids(site: &Site) {
    for (direction, face) in [("up", &site.up.a2b), ("down", &site.up.b2a)] {
        let s = sent(face);
        assert!(
            s.declared_ids.is_empty(),
            "{direction}: DeclareKeyExpr sent: {:?}",
            s.declared_ids
        );
        for (kind, w) in &s.exprs {
            assert_eq!(w.scope, 0, "{direction}: {kind} with an id: {w:?}");
        }
        for (_, _, options, key) in &s.interests {
            assert!(
                !options.keyexprs(),
                "{direction}: interest on {key:?} asks for key expressions: {options}"
            );
        }
    }
}

fn assert_data_delivered(site: &Site) {
    assert_eq!(payloads(&site.svc), [1], "robot→cloud put");
    assert_eq!(request_ids(&site.svc).len(), 1, "robot→cloud query");
    assert_eq!(payloads(&site.app), [2], "cloud→robot put");
    assert_eq!(request_ids(&site.app).len(), 1, "cloud→robot query");
}

fn no_key_id_in_a_whole_exchange(uplink: Uplink) {
    let mut site = Site::new(uplink, true);
    site.declare_both_ends();
    site.exchange();
    assert_data_delivered(&site);

    // replies both ways
    let rid = request_ids(&site.svc)[0];
    reply(&site.svc, rid, "robot1/up/q");
    let rid = request_ids(&site.app)[0];
    reply(&site.app, rid, "robot1/down/q");
    // liveliness gets (Current tokens) from a session of each router
    let local = site.bridge.new_session();
    local.interest(
        30,
        InterestMode::Current,
        InterestOptions::TOKENS,
        "robot1/aorta/*/srv/cloud/**",
    );
    site.svc.interest(
        31,
        InterestMode::Current,
        InterestOptions::TOKENS,
        "robot1/aorta/default/sys/alive/**",
    );
    site.settle();
    // undeclarations both ways
    site.app.undeclare_subscriber(1);
    site.app.undeclare_token(3);
    site.svc.undeclare_subscriber(1);
    site.svc.undeclare_token(3);
    site.settle();

    assert_no_key_ids(&site);
    assert_eq!(
        site.app.recorder().responses().len(),
        1,
        "reply to the robot"
    );
    assert_eq!(site.app.recorder().response_finals().len(), 1);
    assert_eq!(
        site.svc.recorder().responses().len(),
        1,
        "reply to the cloud"
    );
    assert_eq!(site.svc.recorder().response_finals().len(), 1);
    assert!(tokens(&local).contains(&"robot1/aorta/default/srv/cloud/svc".to_string()));
    assert!(finals(&local).contains(&Some(30)));
    assert!(tokens(&site.svc).contains(&"robot1/aorta/default/sys/alive/app".to_string()));
    assert!(finals(&site.svc).contains(&Some(31)));

    let (up, down) = (sent(&site.up.a2b), sent(&site.up.b2a));
    assert_eq!(keys(&up, "push"), ["robot1/up/x"]);
    assert_eq!(keys(&up, "request"), ["robot1/up/q"]);
    assert_eq!(keys(&up, "response"), ["robot1/down/q"]);
    assert_eq!(up.response_finals, 1);
    assert_eq!(keys(&down, "push"), ["robot1/down/s"]);
    assert_eq!(keys(&down, "request"), ["robot1/down/q"]);
    assert_eq!(keys(&down, "response"), ["robot1/up/q"]);
    assert_eq!(down.response_finals, 1);
    assert!(keys(&up, "declare_subscriber").contains(&"robot1/down/s".to_string()));
    assert!(keys(&up, "declare_token").contains(&"robot1/aorta/default/sys/alive/app".to_string()));
    assert!(!keys(&up, "undeclare_subscriber").is_empty());
    assert!(!keys(&up, "undeclare_token").is_empty());
    assert!(keys(&down, "declare_subscriber").contains(&"robot1/up/**".to_string()));
    assert!(!keys(&down, "undeclare_subscriber").is_empty());
    if uplink == Uplink::Leaf {
        assert!(keys(&up, "interest").contains(&"robot1/**".to_string()));
        assert!(keys(&down, "declare_token")
            .contains(&"robot1/aorta/default/srv/cloud/svc".to_string()));
        assert!(!keys(&down, "undeclare_token").is_empty());
    }
}

#[test]
fn should_carry_no_key_id_on_a_leaf_uplink_with_priority_streams() {
    no_key_id_in_a_whole_exchange(Uplink::Leaf);
}

#[test]
fn should_carry_no_key_id_on_a_router_uplink_with_priority_streams() {
    no_key_id_in_a_whole_exchange(Uplink::Router);
}

/// On an ordered link nothing changes: the leaf asks for key expressions, and both ends declare
/// ids to each other.
#[test]
fn should_keep_key_ids_on_an_ordered_leaf_uplink() {
    let mut site = Site::new(Uplink::Leaf, false);
    site.declare_both_ends();
    site.exchange();

    assert_data_delivered(&site);
    let (up, down) = (sent(&site.up.a2b), sent(&site.up.b2a));
    assert!(!up.declared_ids.is_empty());
    assert!(!down.declared_ids.is_empty());
    assert!(up.interests.iter().all(|(_, _, o, _)| o.keyexprs()));
}

/// On an ordered link nothing changes: a router bridge declares ids to its north.
#[test]
fn should_keep_key_ids_on_an_ordered_router_uplink() {
    let mut site = Site::new(Uplink::Router, false);
    site.declare_both_ends();
    site.exchange();

    assert_data_delivered(&site);
    assert!(!sent(&site.up.a2b).declared_ids.is_empty());
}

/// An interest of a session of the bridge is forwarded north without asking for key
/// expressions; after the uplink is closed and opened again, it is sent again the same way,
/// answered with a final under its new id, and later declarations still reach the session.
#[test]
fn should_forward_and_replay_an_interest_without_asking_for_key_expressions() {
    let mut site = Site::new(Uplink::Leaf, true);
    site.svc.declare_subscriber(None, 1, "robot1/m/s");
    site.settle();
    let session = site.bridge.new_session();
    session.interest(
        7,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::SUBSCRIBERS,
        "robot1/m/**",
    );
    site.settle();
    assert_no_key_ids(&site);
    assert!(subscribed(&session, "robot1/m/s"), "not answered");
    assert_eq!(finals(&session), [Some(7)]);

    site.reconnect();
    let up = sent(&site.up.a2b);
    let (id, mode, options, _) = up
        .interests
        .iter()
        .find(|(_, _, _, key)| key.as_deref() == Some("robot1/m/**"))
        .cloned()
        .expect("the interest was not sent again");
    assert_eq!(mode, InterestMode::CurrentFuture);
    assert!(options.subscribers() && !options.keyexprs(), "{options}");
    assert!(sent(&site.up.b2a).declare_finals.contains(&Some(id)));

    site.svc.declare_subscriber(None, 2, "robot1/m/t");
    site.settle();
    assert!(
        subscribed(&session, "robot1/m/t"),
        "a later declaration was missed"
    );
    assert_no_key_ids(&site);
}

/// With an access control on the bridge, full keys are allowed and denied as their keys say, and
/// a denied Request is answered with a final.
#[test]
fn should_apply_the_access_control_to_full_keys() {
    let mut site = Site::build(Uplink::Leaf, true, true);
    site.declare_both_ends();
    site.svc.declare_subscriber(None, 4, "robot1/deny/**");
    site.app
        .declare_queryable(None, 4, "robot1/deny/q", QueryableInfoType::DEFAULT);
    site.settle();

    site.app.put("robot1/up/x", vec![1]);
    site.app.put("robot1/deny/x", vec![9]);
    site.svc.query(11, "robot1/down/q");
    site.svc.query(12, "robot1/deny/q");
    site.settle();

    assert_eq!(
        payloads(&site.svc),
        [1],
        "allowed put delivered, denied put not"
    );
    let to_app: Vec<_> = site
        .app
        .recorder()
        .requests()
        .into_iter()
        .map(|r| r.wire_expr.suffix.to_string())
        .collect();
    assert_eq!(
        to_app,
        ["robot1/down/q"],
        "allowed query delivered, denied query not"
    );
    let finals_to_svc: Vec<_> = site
        .svc
        .recorder()
        .response_finals()
        .into_iter()
        .map(|f| f.rid)
        .collect();
    assert_eq!(
        finals_to_svc,
        [12],
        "the denied query is answered with a final"
    );
    assert_no_key_ids(&site);
}

/// Each end subscribes to a new key under a prefix the other serves and queries it at once, as
/// an action client does with a goal's status key. On the uplink, the Control lane is delayed
/// past the query from the `DeclareKeyExpr` that the query uses, if there is one, and otherwise
/// from its first pending message. Returns the scope each query was sent with (up, down).
fn first_use_race(uplink: Uplink, priority_streams: bool) -> (Site, ExprId, ExprId) {
    let mut site = Site::new(uplink, priority_streams);
    site.svc
        .declare_queryable(None, 1, "robot1/r/**", QueryableInfoType::DEFAULT);
    site.app
        .declare_queryable(None, 1, "robot1/c/**", QueryableInfoType::DEFAULT);
    site.settle();
    site.app.declare_subscriber(None, 2, "robot1/r/status");
    site.app.query(20, "robot1/r/status");
    site.svc.declare_subscriber(None, 2, "robot1/c/status");
    site.svc.query(21, "robot1/c/status");
    site.settle_tether();

    let mut scopes = vec![];
    for up in [true, false] {
        let pending = take_pending(&mut site.up, up);
        let scope = pending
            .iter()
            .find_map(|m| match m {
                Message::Request(r) => Some(r.wire_expr.scope),
                _ => None,
            })
            .expect("the query was not sent");
        let declaration = pending.iter().position(|m| {
            matches!(m, Message::Declare(d)
                if matches!(&d.body, DeclareBody::DeclareKeyExpr(k) if k.id == scope))
        });
        if scope != 0 {
            assert!(
                declaration.is_some(),
                "the query uses id {scope}, not declared with it"
            );
        }
        let to = if up { &site.up.b2a } else { &site.up.a2b };
        deliver_lanes(to, pending, declaration.unwrap_or(0));
        scopes.push(scope);
    }
    site.settle();
    (site, scopes[0], scopes[1])
}

#[test]
fn should_deliver_a_first_use_read_before_the_declarations_on_a_leaf_uplink() {
    let (site, up, down) = first_use_race(Uplink::Leaf, true);
    assert_eq!((up, down), (0, 0));
    assert_eq!(request_ids(&site.svc).len(), 1, "robot→cloud query lost");
    assert_eq!(request_ids(&site.app).len(), 1, "cloud→robot query lost");
    assert_no_key_ids(&site);
}

#[test]
fn should_deliver_a_first_use_read_before_the_declarations_on_a_router_uplink() {
    let (site, up, down) = first_use_race(Uplink::Router, true);
    assert_eq!((up, down), (0, 0));
    assert_eq!(request_ids(&site.svc).len(), 1, "robot→cloud query lost");
    assert_eq!(request_ids(&site.app).len(), 1, "cloud→robot query lost");
    assert_no_key_ids(&site);
}

/// The defect itself: with ids (an ordered link's encoding), delaying only the declaration of
/// the id each query uses loses both queries.
#[test]
fn should_lose_a_first_use_whose_declaration_is_read_after_it_when_ids_are_used() {
    let (site, up, down) = first_use_race(Uplink::Leaf, false);
    assert_ne!(up, 0, "robot→cloud query sent without an id");
    assert_ne!(down, 0, "cloud→robot query sent without an id");
    assert_eq!(request_ids(&site.svc).len(), 0, "robot→cloud");
    assert_eq!(request_ids(&site.app).len(), 0, "cloud→robot");
}

/// Every face whose link is not one ordered stream carries no id, whatever its bound (a QUIC
/// client of the cloud, both ends of the uplink); ordered links (the tether) keep them.
#[test]
fn should_carry_no_ids_on_every_unordered_face_and_ids_on_ordered_ones() {
    try_init_tracing_subscriber();
    let cloud = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([CLIENTS, Region::Local])
        .build();
    let quic_client = cloud.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(CLIENTS)
            .priority_streams(true),
    );
    assert!(quic_client.face.state.no_key_ids);
    let tcp_client = cloud.new_face(FaceDef::default().mode(WhatAmI::Client).region(CLIENTS));
    assert!(!tcp_client.face.state.no_key_ids);

    let site = Site::new(Uplink::Leaf, true);
    assert!(site.up.a2b.face.state.no_key_ids);
    assert!(site.up.b2a.face.state.no_key_ids);
    assert!(!site.tether.a2b.face.state.no_key_ids);
    assert!(!site.tether.b2a.face.state.no_key_ids);
}
