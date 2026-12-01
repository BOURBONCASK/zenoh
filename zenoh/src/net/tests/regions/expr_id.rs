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
use std::collections::HashMap;

use zenoh_core::{zread, zwrite};
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, EMPTY_EXPR_ID},
    network::{
        interest::{InterestMode, InterestOptions},
        Declare, DeclareBody,
    },
};
use zenoh_sync::get_mut_unchecked;

use super::{try_init_tracing_subscriber, FaceDef, Harness, HarnessBuilder, Message, MockFace};
use crate::net::primitives::Primitives;

/// A peer gateway with one local session and one face towards a router, the shape of a
/// ROS 2 process running rmw_zenoh in peer mode next to `rmw_zenohd`.
fn peer_with_router_face() -> (Harness, MockFace, MockFace) {
    try_init_tracing_subscriber();
    let peer = HarnessBuilder::new()
        .mode(WhatAmI::Peer)
        .subregions([Region::Local])
        .build();
    let router = peer.new_face(
        FaceDef::default()
            .mode(WhatAmI::Router)
            .remote_bound(Bound::South),
    );
    let session = peer.new_session();
    (peer, router, session)
}

/// Take every remaining expr id of `face`, as if 65 535 key expressions were mapped on it.
fn exhaust_expr_ids(face: &MockFace) {
    let mut state = face.face.state.clone();
    let _tables = zwrite!(face.face.tables.tables);
    let ids = &mut get_mut_unchecked(&mut state).local_expr_ids;
    while ids.allocate(|_| false).is_some() {}
}

fn local_mappings(face: &MockFace) -> usize {
    let _tables = zread!(face.face.tables.tables);
    face.face.state.local_mappings.len()
}

/// Key expressions of the `UndeclareToken`s received by `face`, resolved against the mappings
/// live when each one arrived, or `None` when its scope was not mapped.
fn undeclared_token_keys(face: &MockFace) -> Vec<Option<String>> {
    face.recorder().with_messages(|msgs| {
        let mut live: HashMap<ExprId, String> = HashMap::new();
        let mut keys = Vec::new();
        for msg in msgs {
            let Message::Declare(Declare { body, .. }) = msg else {
                continue;
            };
            match body {
                DeclareBody::DeclareKeyExpr(d) => {
                    live.insert(d.id, d.wire_expr.suffix.to_string());
                }
                DeclareBody::UndeclareKeyExpr(u) => {
                    live.remove(&u.id);
                }
                DeclareBody::UndeclareToken(u) => {
                    let wire_expr = &u.ext_wire_expr.wire_expr;
                    keys.push(if wire_expr.scope == EMPTY_EXPR_ID {
                        Some(wire_expr.suffix.to_string())
                    } else {
                        live.get(&wire_expr.scope)
                            .map(|prefix| format!("{prefix}{}", wire_expr.suffix))
                    });
                }
                _ => {}
            }
        }
        keys
    })
}

/// Declare then undeclare `cycles` liveliness tokens, each on a key never used before.
fn churn_tokens(session: &MockFace, cycles: u32) {
    for i in 0..cycles {
        session.declare_token(None, i, format!("churn/k{i:09}/leaf"));
        session.undeclare_token(i);
    }
}

#[test]
fn should_not_keep_expr_ids_of_undeclared_tokens() {
    let (_peer, router, session) = peer_with_router_face();

    churn_tokens(&session, 1_000);

    assert_eq!(local_mappings(&router), 0);
}

#[test]
fn should_send_undeclare_keyexpr_after_the_mapped_token_is_undeclared() {
    let (_peer, router, session) = peer_with_router_face();

    churn_tokens(&session, 1);

    let mappings = router.recorder().keyexpr_mappings();
    let id = mappings[0].0;
    assert_eq!(
        mappings,
        vec![(id, Some("churn/k000000000/leaf".into())), (id, None)]
    );
}

#[test]
fn should_not_reuse_a_released_expr_id_for_the_next_declaration() {
    let (_peer, router, session) = peer_with_router_face();

    churn_tokens(&session, 2);

    let declared: Vec<ExprId> = router
        .recorder()
        .keyexpr_mappings()
        .into_iter()
        .filter_map(|(id, expr)| expr.map(|_| id))
        .collect();
    assert_ne!(declared[0], declared[1]);
}

#[test]
fn should_keep_routing_declarations_after_more_than_u16_max_churn_cycles() {
    let (_peer, router, session) = peer_with_router_face();

    churn_tokens(&session, u16::MAX as u32 + 1_000);

    assert_eq!(router.recorder().tokens().len(), u16::MAX as usize + 1_000);
}

#[test]
fn should_undeclare_an_expr_id_before_declaring_it_again() {
    let (_peer, router, session) = peer_with_router_face();

    churn_tokens(&session, u16::MAX as u32 + 1_000);

    let mut live: HashMap<ExprId, bool> = HashMap::new();
    for (id, expr) in router.recorder().keyexpr_mappings() {
        let was_live = live.insert(id, expr.is_some()).unwrap_or(false);
        assert!(
            !(was_live && expr.is_some()),
            "expr id {id} redeclared while still mapped"
        );
    }
}

#[test]
fn should_fall_back_to_the_full_key_when_every_expr_id_is_in_use() {
    let (_peer, router, session) = peer_with_router_face();
    exhaust_expr_ids(&router);

    session.declare_token(None, 0, "live/overflow/leaf");

    let token = router.recorder().tokens().pop().unwrap();
    assert_eq!(
        (token.wire_expr.scope, token.wire_expr.suffix.to_string()),
        (EMPTY_EXPR_ID, "live/overflow/leaf".to_string())
    );
}

#[test]
fn should_map_new_keys_again_once_an_expr_id_is_released() {
    let (_peer, router, session) = peer_with_router_face();
    session.declare_token(None, 0, "live/first/leaf");
    exhaust_expr_ids(&router);
    session.undeclare_token(0);

    session.declare_token(None, 1, "live/second/leaf");

    let token = router.recorder().tokens().pop().unwrap();
    assert_ne!(token.wire_expr.scope, EMPTY_EXPR_ID);
}

#[test]
fn should_not_send_undeclare_keyexpr_to_a_closing_face() {
    let (_peer, router, session) = peer_with_router_face();
    session.declare_token(None, 0, "a/b/c");
    session.declare_token(None, 1, "a/b");
    router.declare_subscriber(None, 0, "a/b/c");
    session.undeclare_token(0);
    session.undeclare_token(1);
    router.recorder().clear();

    router.face.send_close();

    assert!(router
        .recorder()
        .keyexpr_mappings()
        .iter()
        .all(|(_, expr)| expr.is_some()));
}

#[test]
fn should_resolve_the_key_of_a_token_undeclared_to_a_face_that_never_saw_it_declared() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let client = router.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    );
    let session = router.new_session();
    session.declare_token(None, 0, "a/b");
    let options = InterestOptions::KEYEXPRS + InterestOptions::TOKENS;
    client.interest(1, InterestMode::Future, options, "a/**");
    client.interest(2, InterestMode::Current, options, "a/**");

    session.undeclare_token(0);

    assert_eq!(
        undeclared_token_keys(&client),
        vec![Some("a/b".to_string())]
    );
}

/// A face whose transport owns its messages (a hand-over rule selects its link). What is
/// written for such a face may wait in the transport while the link is slow, so it never names
/// a key expression id that the peer declared: the peer retires its ids when it likes, and
/// what waited would arrive naming an id that is gone, or that stands for another key by then.
mod held_messages {
    use zenoh_protocol::{
        core::{Bound, Region, WhatAmI, WireExpr, EMPTY_EXPR_ID},
        network::{declare::queryable::ext::QueryableInfoType, Mapping},
    };

    use super::super::{
        try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
        HarnessBuilder, MockFace,
    };

    /// The id that the peer declares, and its key expression.
    const PEER_ID: u16 = 5;
    const PEER_KEY: &str = "audit/key";

    /// A router ("robot") with a session, linked to another router ("cloud") that has
    /// declared [`PEER_ID`] for [`PEER_KEY`] on the link. `holds`: the transport of the robot's
    /// face for the cloud owns its messages.
    struct Uplink {
        _robot: Harness,
        _cloud: Harness,
        link: EstablishedConnection,
        session: MockFace,
    }

    impl Uplink {
        fn new(holds: bool) -> Self {
            try_init_tracing_subscriber();
            let router = || {
                HarnessBuilder::new()
                    .mode(WhatAmI::Router)
                    .subregions([Region::Local])
                    .handover(holds)
                    .build()
            };
            let (robot, cloud) = (router(), router());
            let session = robot.new_session();
            let mut link = Connection {
                a: &robot,
                b: &cloud,
                a2b: FaceDef::default()
                    .mode(WhatAmI::Router)
                    .holds_messages(holds),
                b2a: FaceDef::default().mode(WhatAmI::Router),
            }
            .establish();
            link.bi_fwd();
            // What the cloud declares arrives on the robot's face for it.
            link.a2b.declare_keyexpr(None, PEER_ID, PEER_KEY);
            Self {
                _robot: robot,
                _cloud: cloud,
                link,
                session,
            }
        }

        /// The robot's face for the cloud: what the robot receives from the cloud is injected
        /// here, and what the robot writes for the cloud is recorded here.
        fn uplink(&self) -> &MockFace {
            &self.link.a2b
        }

        /// The full key expression that `wire_expr`, written by the robot for the cloud,
        /// stands for, when it names no id of the cloud.
        fn own_key(&self, wire_expr: &WireExpr) -> Option<String> {
            if wire_expr.scope == EMPTY_EXPR_ID {
                return Some(wire_expr.suffix.to_string());
            }
            if wire_expr.mapping != Mapping::Sender {
                return None;
            }
            // The last declaration of the id that the robot sent before.
            self.uplink()
                .recorder()
                .keyexpr_mappings()
                .into_iter()
                .rev()
                .find(|(id, _)| *id == wire_expr.scope)
                .and_then(|(_, key)| key)
                .map(|key| key + wire_expr.suffix.as_ref())
        }
    }

    /// The id of the peer, with this suffix.
    fn peer_key(suffix: &str) -> (u16, Mapping, String) {
        (PEER_ID, Mapping::Receiver, suffix.to_string())
    }

    fn parts(wire_expr: &WireExpr) -> (u16, Mapping, String) {
        (
            wire_expr.scope,
            wire_expr.mapping,
            wire_expr.suffix.to_string(),
        )
    }

    // A publication that a router forwards to a router that has declared an id for a prefix
    // of its key is written with that id: the shortest key on the wire. This is what every
    // face does whose transport does not hold messages, and it does not change.
    #[test]
    fn should_write_a_publication_with_an_expr_id_of_the_peer_on_any_other_face() {
        let net = Uplink::new(false);
        net.uplink().declare_subscriber(None, 0, "audit/**");

        net.session.put("audit/key/x", vec![1]);

        let sent = net.uplink().recorder().pushes();
        assert_eq!(sent.len(), 1, "the publication has a route to the cloud");
        assert_eq!(parts(&sent[0].wire_expr), peer_key("/x"));
    }

    #[test]
    fn should_not_write_a_publication_with_an_expr_id_of_the_peer() {
        let net = Uplink::new(true);
        net.uplink().declare_subscriber(None, 0, "audit/**");

        net.session.put("audit/key/x", vec![1]);

        let sent = net.uplink().recorder().pushes();
        assert_eq!(sent.len(), 1, "the publication has a route to the cloud");
        assert_eq!(
            net.own_key(&sent[0].wire_expr).as_deref(),
            Some("audit/key/x"),
            "written as {:?}",
            parts(&sent[0].wire_expr)
        );
    }

    #[test]
    fn should_not_write_a_query_with_an_expr_id_of_the_peer() {
        for holds in [false, true] {
            let net = Uplink::new(holds);
            let info = QueryableInfoType {
                complete: true,
                distance: 0,
            };
            net.uplink().declare_queryable(None, 0, "audit/**", info);

            net.session.query(1, "audit/key/x");

            let sent = net.uplink().recorder().requests();
            assert_eq!(sent.len(), 1, "the query has a route to the cloud");
            if holds {
                assert_eq!(
                    net.own_key(&sent[0].wire_expr).as_deref(),
                    Some("audit/key/x"),
                    "written as {:?}",
                    parts(&sent[0].wire_expr)
                );
            } else {
                assert_eq!(parts(&sent[0].wire_expr), peer_key("/x"));
            }
        }
    }

    // A declaration names a key expression too. One whose key starts where an id of the peer
    // stands is written with that id on any other face; here it is written with an id of this
    // node, declared in front of it, or in full.
    #[test]
    fn should_not_write_a_declaration_with_an_expr_id_of_the_peer() {
        for holds in [false, true] {
            let net = Uplink::new(holds);

            net.session.declare_subscriber(None, 0, "audit/key/**");

            let sent = net.uplink().recorder().subscribers();
            assert_eq!(sent.len(), 1, "the subscription is declared to the cloud");
            if holds {
                assert_eq!(
                    net.own_key(&sent[0].wire_expr).as_deref(),
                    Some("audit/key/**"),
                    "written as {:?}",
                    parts(&sent[0].wire_expr)
                );
            } else {
                assert_eq!(parts(&sent[0].wire_expr), peer_key("/**"));
            }
        }
    }

    // What this node has declared an id for is still written with that id: the sender of the
    // transport keeps the retirement of such an id behind its uses.
    #[test]
    fn should_write_a_publication_with_an_expr_id_of_this_node() {
        let net = Uplink::new(true);
        net.uplink().declare_subscriber(None, 0, "audit/**");
        net.session.declare_subscriber(None, 0, "audit/key/**");
        let declared = net.uplink().recorder().subscribers()[0].wire_expr.clone();

        net.session.put("audit/key/x", vec![1]);

        let sent = net.uplink().recorder().pushes();
        assert_eq!(sent.len(), 1, "the publication has a route to the cloud");
        assert_eq!(
            net.own_key(&sent[0].wire_expr).as_deref(),
            Some("audit/key/x")
        );
        if declared.scope != EMPTY_EXPR_ID {
            assert_eq!(
                parts(&sent[0].wire_expr),
                (declared.scope, Mapping::Sender, "/x".to_string())
            );
        }
    }

    // The same choice in a node that is a client of the router behind the link.
    #[test]
    fn should_not_write_with_an_expr_id_of_the_peer_as_a_client() {
        for holds in [false, true] {
            try_init_tracing_subscriber();
            let client = Harness::new_client();
            let router = client.new_face(
                FaceDef::default()
                    .region(Region::North)
                    .remote_bound(Bound::South)
                    .mode(WhatAmI::Router)
                    .holds_messages(holds),
            );
            let session = client.new_session();
            router.declare_keyexpr(None, PEER_ID, PEER_KEY);
            router.declare_subscriber(None, 0, "audit/**");

            session.put("audit/key/x", vec![1]);

            let sent = router.recorder().pushes();
            assert_eq!(
                sent.len(),
                1,
                "a client sends its publications to its router"
            );
            if holds {
                let key = &sent[0].wire_expr;
                assert_eq!(
                    (key.scope, key.suffix.as_ref()),
                    (EMPTY_EXPR_ID, "audit/key/x"),
                    "written as {:?}",
                    parts(key)
                );
            } else {
                assert_eq!(parts(&sent[0].wire_expr), peer_key("/x"));
            }
        }
    }
}

mod router_mesh {
    use std::sync::Arc;

    use zenoh_protocol::{
        core::WireExpr,
        network::{declare::queryable::ext::QueryableInfoType, Mapping},
    };

    use super::*;
    use crate::net::{
        routing::dispatcher::resource::Resource,
        tests::regions::{Connection, EstablishedConnection},
    };

    fn two_meshed_routers() -> (Harness, Harness, EstablishedConnection) {
        try_init_tracing_subscriber();
        let r0 = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::Local])
            .build();
        let r1 = HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::Local])
            .build();
        let mut conn = Connection {
            a: &r0,
            b: &r1,
            a2b: FaceDef::default().mode(WhatAmI::Router),
            b2a: FaceDef::default().mode(WhatAmI::Router),
        }
        .establish();
        conn.bi_fwd();
        (r0, r1, conn)
    }

    fn weak_resource(h: &Harness, key: &str) -> std::sync::Weak<Resource> {
        Resource::get_resource(zread!(h.gateway.tables.tables).data._get_root(), key)
            .map(|res| Arc::downgrade(&res))
            .unwrap_or_else(|| panic!("resource {key} should exist while declared"))
    }

    /// Declare a subscriber, a queryable and a token on r0, undeclare them, and return the keys
    /// whose resources are still alive on either router.
    fn churn_one_of_each(
        r0: &Harness,
        r1: &Harness,
        conn: &mut EstablishedConnection,
    ) -> Vec<String> {
        const KEYS: [&str; 3] = ["m/sub/leaf", "m/qabl/leaf", "m/token/leaf"];
        let s = r0.new_session();
        s.declare_subscriber(None, 1, KEYS[0]);
        s.declare_queryable(None, 2, KEYS[1], QueryableInfoType::DEFAULT);
        s.declare_token(None, 3, KEYS[2]);
        conn.bi_fwd();
        let weak = [("r0", r0), ("r1", r1)]
            .map(|(name, h)| KEYS.map(|key| (format!("{name}:{key}"), weak_resource(h, key))));
        s.undeclare_subscriber(1);
        s.undeclare_queryable(2);
        s.undeclare_token(3);
        conn.bi_fwd();
        weak.into_iter()
            .flatten()
            .filter(|(_, res)| res.upgrade().is_some())
            .map(|(key, _)| key)
            .collect()
    }

    /// Resources of declarations forwarded over a router-to-router face are released on both
    /// routers once undeclared (the mapped path).
    #[test]
    fn should_release_resources_on_both_routers() {
        let (r0, r1, mut conn) = two_meshed_routers();

        let alive = churn_one_of_each(&r0, &r1, &mut conn);

        assert_eq!(alive, Vec::<String>::new());
        assert_eq!(local_mappings(&conn.a2b), 0);
    }

    /// Same, when the face fell back to full keys because its id space is exhausted.
    #[test]
    fn should_release_resources_on_both_routers_with_full_keys() {
        let (r0, r1, mut conn) = two_meshed_routers();
        exhaust_expr_ids(&conn.a2b);

        let alive = churn_one_of_each(&r0, &r1, &mut conn);

        assert_eq!(alive, Vec::<String>::new());
    }

    /// r1 routes `a/b/c` to r0's `a/**` subscriber using r0's id for `a/b` (mapping=Receiver).
    /// After r0 releases that id, r1 must stop using it.
    #[test]
    fn should_keep_delivering_a_child_key_after_its_parent_expr_id_is_released() {
        let (r0, r1, mut conn) = two_meshed_routers();
        let wild = r0.new_session();
        wild.declare_subscriber(None, 1, "a/**");
        let parent = r0.new_session();
        parent.declare_subscriber(None, 1, "a/b");
        let publisher = r1.new_session();
        publisher.declare_keyexpr(None, 1, "a/b/c");
        conn.bi_fwd();
        let put = |n: u8| {
            publisher.put(
                WireExpr {
                    scope: 1,
                    suffix: "".into(),
                    mapping: Mapping::Sender,
                },
                vec![n],
            )
        };

        put(0);
        conn.bi_fwd();
        assert_eq!(wild.recorder().pushes().len(), 1);

        parent.undeclare_subscriber(1);
        conn.bi_fwd();
        put(1);
        conn.bi_fwd();

        let sent: Vec<_> = conn
            .b2a
            .recorder()
            .pushes()
            .into_iter()
            .map(|p| p.wire_expr.to_owned())
            .collect();
        let undeclared = conn
            .a2b
            .recorder()
            .keyexpr_mappings()
            .into_iter()
            .filter(|(_, e)| e.is_none())
            .count();
        assert_eq!(
            wild.recorder().pushes().len(),
            2,
            "r1 sent {sent:?} to r0; r0 sent {undeclared} UndeclareKeyExpr"
        );
    }

    /// Same as above, once r0 has reused the released id for another key: r1's stale route then
    /// makes r0 deliver `a/b/c` samples as `z/y/c`.
    #[test]
    fn should_not_deliver_a_child_key_under_the_key_that_reused_its_parent_expr_id() {
        let (r0, r1, mut conn) = two_meshed_routers();
        let wild = r0.new_session();
        wild.declare_subscriber(None, 1, "a/**");
        let parent = r0.new_session();
        parent.declare_subscriber(None, 1, "a/b");
        let publisher = r1.new_session();
        publisher.declare_keyexpr(None, 1, "a/b/c");
        conn.bi_fwd();
        let put = || {
            publisher.put(
                WireExpr {
                    scope: 1,
                    suffix: "".into(),
                    mapping: Mapping::Sender,
                },
                vec![0],
            )
        };
        put();
        conn.bi_fwd();
        assert_eq!(wild.recorder().pushes().len(), 1);

        exhaust_expr_ids(&conn.a2b);
        parent.undeclare_subscriber(1);
        let victim = r0.new_session();
        victim.declare_subscriber(None, 1, "z/y/**");
        conn.bi_fwd();
        put();
        conn.bi_fwd();

        let misdelivered: Vec<_> = victim
            .recorder()
            .pushes()
            .into_iter()
            .map(|p| p.wire_expr.suffix.to_string())
            .collect();
        assert_eq!(misdelivered, Vec::<String>::new());
        assert_eq!(wild.recorder().pushes().len(), 2);
    }
}
