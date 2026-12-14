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

//! Release of the expr ids a node declared to its faces: an id is released only once its
//! resource is held by nothing but this node's mappings and the id went unused, in either
//! direction, for the minimum age; a released id is reused only after the minimum age again.
//!
//! Time is driven by the tables' test clock and examination turns are run explicitly, so no test
//! sleeps.

use std::{
    sync::{Arc, Weak},
    time::Duration,
};

use zenoh_buffers::buffer::SplitBuffer;
use zenoh_core::zread;
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, WireExpr, EMPTY_EXPR_ID},
    network::{
        declare::queryable::ext::QueryableInfoType,
        interest::{InterestMode, InterestOptions},
        response, Mapping, Response, ResponseFinal,
    },
    zenoh::{query::ConsolidationMode, Put, Reply, ResponseBody},
};
use zenoh_transport::TransportPeerEventHandler;

use super::{
    expr_id::{advance, candidates, reclaim_all, reclaim_turn, root},
    try_init_tracing_subscriber, FaceDef, Harness, HarnessBuilder, MockFace,
};
use crate::net::{
    primitives::Primitives,
    routing::dispatcher::resource::{Resource, EXPR_ID_MIN_AGE},
};

const TICK: Duration = Duration::from_millis(100);

/// A peer gateway with one local session and `n` faces towards routers.
fn peer_with_router_faces(n: usize) -> (Harness, Vec<MockFace>, MockFace) {
    try_init_tracing_subscriber();
    let peer = HarnessBuilder::new()
        .mode(WhatAmI::Peer)
        .subregions([Region::Local])
        .build();
    let routers = (0..n)
        .map(|_| {
            peer.new_face(
                FaceDef::default()
                    .mode(WhatAmI::Router)
                    .remote_bound(Bound::South),
            )
        })
        .collect();
    let session = peer.new_session();
    (peer, routers, session)
}

/// The id `face`'s node declared to it for `key`, if any.
fn local_id(face: &MockFace, key: &str) -> Option<ExprId> {
    let _tables = zread!(face.face.tables.tables);
    face.face
        .state
        .local_mappings
        .iter()
        .find(|(_, res)| res.expr() == key)
        .map(|(id, _)| *id)
}

fn local_mappings(face: &MockFace) -> usize {
    let _tables = zread!(face.face.tables.tables);
    face.face.state.local_mappings.len()
}

fn resource(face: &MockFace, key: &str) -> Arc<Resource> {
    let _tables = zread!(face.face.tables.tables);
    face.face
        .state
        .local_mappings
        .values()
        .find(|res| res.expr() == key)
        .cloned()
        .unwrap()
}

/// Ids `face` was told to undeclare, in order.
fn undeclared_ids(face: &MockFace) -> Vec<ExprId> {
    face.recorder()
        .keyexpr_mappings()
        .into_iter()
        .filter_map(|(id, expr)| expr.is_none().then_some(id))
        .collect()
}

/// Wire expressions of the pushes `face` received, in order.
fn push_scopes(face: &MockFace) -> Vec<(ExprId, String)> {
    face.recorder()
        .pushes()
        .into_iter()
        .map(|p| (p.wire_expr.scope, p.wire_expr.suffix.to_string()))
        .collect()
}

/// The peer addresses us with our own id.
fn receiver(id: ExprId) -> WireExpr<'static> {
    WireExpr {
        scope: id,
        suffix: "".into(),
        mapping: Mapping::Receiver,
    }
}

/// Maps `key` on every router face (the token is propagated with an id), then removes the token,
/// so that the mappings are the key's only holders and it becomes a candidate.
fn map_then_release_holder(session: &MockFace, key: &str) {
    session.declare_token(None, 0, key.to_string());
    session.undeclare_token(0);
}

#[test]
fn should_keep_the_mapping_until_it_has_been_unused_for_the_min_age() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();

    advance(router, EXPR_ID_MIN_AGE - TICK);
    reclaim_turn(router);
    let before = (local_id(router, "a/b"), undeclared_ids(router));
    advance(router, TICK);
    reclaim_turn(router);

    assert_eq!(before, (Some(id), Vec::<ExprId>::new()));
    assert_eq!(
        (local_id(router, "a/b"), undeclared_ids(router)),
        (None, vec![id])
    );
}

#[test]
fn should_queue_a_resource_once_however_often_it_is_cleaned() {
    let (_peer, _routers, session) = peer_with_router_faces(1);

    map_then_release_holder(&session, "a/b");
    map_then_release_holder(&session, "a/b");
    map_then_release_holder(&session, "a/b");

    assert_eq!(candidates(&session), 1);
}

#[test]
fn should_route_a_put_made_just_before_the_holder_left_with_the_mapping_still_declared() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    router.declare_subscriber(None, 0, "a/**");
    session.declare_token(None, 0, "a/b");
    let id = local_id(router, "a/b").unwrap();

    session.put("a/b", vec![1]);
    session.undeclare_token(0);
    reclaim_turn(router);

    assert_eq!(push_scopes(router), vec![(id, String::new())]);
    assert_eq!(undeclared_ids(router), Vec::<ExprId>::new());
}

#[test]
fn should_not_release_while_puts_keep_using_the_id_through_a_cached_route() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    router.declare_subscriber(None, 0, "a/**");
    session.declare_token(None, 0, "a/b");
    session.put("a/b", vec![0]); // warm the route cache
    session.undeclare_token(0);
    let id = local_id(router, "a/b").unwrap();

    for i in 0..5 {
        advance(router, EXPR_ID_MIN_AGE - TICK);
        session.put("a/b", vec![i]);
        advance(router, TICK);
        reclaim_turn(router);
    }

    assert_eq!(local_id(router, "a/b"), Some(id));
    assert_eq!(undeclared_ids(router), Vec::<ExprId>::new());
    assert!(push_scopes(router)
        .iter()
        .all(|scope| scope == &(id, String::new())));
}

#[test]
fn should_release_once_puts_stop() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    router.declare_subscriber(None, 0, "a/**");
    session.declare_token(None, 0, "a/b");
    session.undeclare_token(0);
    let id = local_id(router, "a/b").unwrap();
    advance(router, EXPR_ID_MIN_AGE - TICK);
    session.put("a/b", vec![0]);
    advance(router, TICK);
    reclaim_turn(router);
    assert_eq!(local_id(router, "a/b"), Some(id));

    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);

    assert_eq!(undeclared_ids(router), vec![id]);
}

#[test]
fn should_not_release_while_the_peer_keeps_addressing_us_with_the_id() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    session.declare_subscriber(None, 0, "a/**"); // only a wildcard subscriber matches a/b
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();

    for i in 0..5 {
        advance(router, EXPR_ID_MIN_AGE - TICK);
        router.put(receiver(id), vec![i]);
        advance(router, TICK);
        reclaim_turn(router);
    }

    assert_eq!(local_id(router, "a/b"), Some(id));
    assert_eq!(undeclared_ids(router), Vec::<ExprId>::new());
    assert_eq!(session.recorder().pushes().len(), 5);
}

#[test]
fn should_not_release_while_queries_and_replies_use_the_id() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    router.declare_queryable(None, 0, "a/**", QueryableInfoType::DEFAULT);
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();

    advance(router, EXPR_ID_MIN_AGE - TICK);
    session.query(1, "a/b");
    advance(router, TICK);
    reclaim_turn(router);
    let request = router.recorder().requests().pop().unwrap();
    advance(router, EXPR_ID_MIN_AGE - TICK);
    router.face.send_response(&mut Response {
        rid: request.id,
        wire_expr: receiver(id),
        payload: ResponseBody::Reply(Reply {
            consolidation: ConsolidationMode::DEFAULT,
            ext_unknown: vec![],
            payload: Put::default().into(),
        }),
        ext_qos: response::ext::QoSType::DEFAULT,
        ext_tstamp: None,
        ext_respid: None,
        ext_ts_stack: None,
    });
    router.face.send_response_final(&mut ResponseFinal {
        rid: request.id,
        ext_qos: response::ext::QoSType::DEFAULT,
        ext_tstamp: None,
    });
    advance(router, TICK);
    reclaim_turn(router);

    assert_eq!(
        (request.wire_expr.scope, request.wire_expr.mapping),
        (id, Mapping::Sender)
    );
    assert_eq!(session.recorder().responses().len(), 1);
    assert_eq!(local_id(router, "a/b"), Some(id));
}

#[test]
fn should_not_release_an_id_a_declaration_has_just_used_as_its_prefix() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();
    router.recorder().clear();

    advance(router, EXPR_ID_MIN_AGE - TICK);
    session.declare_subscriber(None, 0, "a/b/**");
    session.undeclare_subscriber(0);
    advance(router, TICK);
    reclaim_turn(router);

    let declared = router.recorder().subscribers().pop().unwrap();
    assert_eq!(
        (
            declared.wire_expr.scope,
            declared.wire_expr.suffix.to_string()
        ),
        (id, "/**".to_string())
    );
    assert_eq!(local_id(router, "a/b"), Some(id));
}

#[test]
fn should_release_the_ids_of_every_face_together_and_route_with_full_keys_after() {
    let (_peer, routers, session) = peer_with_router_faces(2);
    let (a, b) = (&routers[0], &routers[1]);
    a.declare_subscriber(None, 0, "a/**");
    session.declare_token(None, 0, "a/b");
    session.put("a/b", vec![0]); // warm the route cache with a's id
    session.undeclare_token(0);
    let (x, y) = (local_id(a, "a/b").unwrap(), local_id(b, "a/b").unwrap());
    advance(a, EXPR_ID_MIN_AGE - TICK);
    b.put(receiver(y), vec![0]); // only b's id is used
    advance(a, TICK);
    reclaim_turn(a);
    let kept = (local_id(a, "a/b"), local_id(b, "a/b"));
    advance(a, EXPR_ID_MIN_AGE);
    reclaim_turn(a);

    session.put("a/b", vec![1]);

    assert_eq!(kept, (Some(x), Some(y)));
    assert_eq!((undeclared_ids(a), undeclared_ids(b)), (vec![x], vec![y]));
    assert_ne!(push_scopes(a).last().unwrap().0, x);
}

#[test]
fn should_look_again_later_while_something_unknown_holds_the_resource() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();
    let held = resource(router, "a/b"); // e.g. a query in flight holding its prefix

    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);
    let while_held = (local_id(router, "a/b"), candidates(router));
    drop(held);
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);

    assert_eq!(while_held, (Some(id), 1));
    assert_eq!(undeclared_ids(router), vec![id]);
}

/// Moves the clock past the minimum age, then lets `n` unrelated keys come and go on `session`:
/// each removal runs one `clean`, which examines the due candidates as any later cleanup would.
fn age_then_unrelated_cleanups(session: &MockFace, n: u32) {
    advance(session, EXPR_ID_MIN_AGE);
    for i in 0..n {
        session.declare_token(None, 1_000 + i, format!("unrelated/{i}"));
        session.undeclare_token(1_000 + i);
    }
}

#[test]
fn should_release_an_id_whose_resource_was_still_held_when_its_last_declared_holder_left() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    session.declare_token(None, 0, "a/b");
    let id = local_id(router, "a/b").unwrap();
    let in_flight = resource(router, "a/b"); // e.g. a routed query still holding its prefix

    session.undeclare_token(0);
    drop(in_flight); // no `clean` follows
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert!(undeclared_ids(router).contains(&id));
    assert_eq!(local_id(router, "a/b"), None);
}

/// A face of a client attached to `router`.
fn client_face(router: &Harness) -> MockFace {
    router.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    )
}

#[test]
fn should_release_an_id_whose_resource_a_key_interest_held_until_its_final() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let client = client_face(&router);
    client.interest(
        1,
        InterestMode::CurrentFuture,
        InterestOptions::KEYEXPRS + InterestOptions::TOKENS,
        "a/b",
    );
    let session = router.new_session();
    session.declare_token(None, 0, "a/b");
    let id = local_id(&client, "a/b").unwrap();

    session.undeclare_token(0);
    client.interest(1, InterestMode::Final, InterestOptions::empty(), "a/b"); // no `clean`
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert!(undeclared_ids(&client).contains(&id));
    assert_eq!(local_id(&client, "a/b"), None);
}

#[test]
fn should_release_an_id_once_a_closed_face_that_mapped_the_key_twice_is_gone() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let mapped = client_face(&router);
    mapped.interest(
        1,
        InterestMode::Future,
        InterestOptions::KEYEXPRS + InterestOptions::TOKENS,
        "a/**",
    );
    let other = client_face(&router);
    other.declare_keyexpr(None, 1, "a/b");
    other.declare_keyexpr(None, 2, "a/b");
    let session = router.new_session();
    map_then_release_holder(&session, "a/b");
    let id = local_id(&mapped, "a/b").unwrap();
    age_then_unrelated_cleanups(&session, 2);
    let while_mapped_by_other = local_id(&mapped, "a/b");

    other
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert_eq!(while_mapped_by_other, Some(id));
    assert!(undeclared_ids(&mapped).contains(&id));
    assert_eq!(local_id(&mapped, "a/b"), None);
}

#[test]
fn should_release_at_most_one_budget_of_candidates_in_a_face_close() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let watcher = client_face(&router);
    watcher.interest(
        1,
        InterestMode::Future,
        InterestOptions::KEYEXPRS + InterestOptions::TOKENS,
        "**",
    );
    let session = router.new_session();
    for i in 0..20 {
        map_then_release_holder(&session, &format!("old/{i}"));
    }
    advance(&session, EXPR_ID_MIN_AGE);
    let closing = client_face(&router);
    for i in 0..30 {
        closing.declare_token(None, i, format!("new/{i}"));
    }
    watcher.recorder().clear();

    closing
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();
    let in_the_close = undeclared_ids(&watcher).len();
    for i in 0..2 {
        session.declare_token(None, 1_000 + i, format!("unrelated/{i}"));
        session.undeclare_token(1_000 + i);
    }

    // the close ran one turn for all its cleans; ordinary cleans continue from there
    assert_eq!(in_the_close, 8);
    assert_eq!(undeclared_ids(&watcher).len(), 20);
}

#[test]
fn should_queue_the_resource_again_once_a_child_that_held_it_is_removed() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();
    session.declare_token(None, 1, "a/b/c");
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);
    let while_child = candidates(router);

    session.undeclare_token(1);
    let after_child = candidates(router);
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_all(router); // releases a/b/c, which queues a/b again
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_all(router);

    assert_eq!(while_child, 0);
    assert!(after_child >= 1);
    assert!(undeclared_ids(router).contains(&id));
    assert_eq!(local_id(router, "a/b"), None);
}

#[test]
fn should_examine_a_bounded_number_of_candidates_per_turn() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    for i in 0..20 {
        map_then_release_holder(&session, &format!("k/{i}"));
    }
    advance(router, EXPR_ID_MIN_AGE);

    reclaim_turn(router);

    assert_eq!(undeclared_ids(router).len(), 8);
    assert_eq!(local_mappings(router), 12);
}

#[test]
fn should_free_the_resources_of_churned_keys_after_the_min_age() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    let mut weak: Vec<Weak<Resource>> = Vec::new();
    for i in 0..1_000u32 {
        let key = format!("churn/k{i:09}/leaf");
        map_then_release_holder(&session, &key);
        if i % 100 == 0 {
            weak.push(Arc::downgrade(&resource(router, &key)));
        }
    }
    let pinned = local_mappings(router);

    advance(router, EXPR_ID_MIN_AGE);
    reclaim_all(router);

    assert_eq!(pinned, 1_000);
    assert_eq!((local_mappings(router), candidates(router)), (0, 0));
    assert!(weak.iter().all(|w| w.upgrade().is_none()));
    let root = root(router);
    let _tables = zread!(router.face.tables.tables);
    assert!(!Resource::print_tree(&root).contains("churn/k"));
}

#[test]
fn should_send_no_undeclare_to_a_closing_face() {
    let (_peer, routers, session) = peer_with_router_faces(2);
    let (closing, other) = (&routers[0], &routers[1]);
    for i in 0..4 {
        map_then_release_holder(&session, &format!("c/{i}"));
    }
    advance(closing, EXPR_ID_MIN_AGE);
    closing.recorder().clear();

    closing.face.send_close(); // its cleanups examine the due candidates
    let to_closing = undeclared_ids(closing);
    advance(other, EXPR_ID_MIN_AGE);
    reclaim_all(other);

    assert_eq!(to_closing, Vec::<ExprId>::new());
    assert_eq!(undeclared_ids(other).len(), 4);
    assert_eq!(local_mappings(other), 0);
}

#[test]
fn should_not_hand_out_a_released_id_again_before_the_min_age() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "old/key");
    let id = local_id(router, "old/key").unwrap();
    super::expr_id::exhaust_expr_ids(router);
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router); // releases `id`

    advance(router, EXPR_ID_MIN_AGE - TICK);
    session.declare_token(None, 1, "new/one");
    advance(router, TICK);
    session.declare_token(None, 2, "new/two");

    let tokens = router.recorder().tokens();
    let scopes: Vec<_> = tokens[tokens.len() - 2..]
        .iter()
        .map(|t| t.wire_expr.scope)
        .collect();
    assert_eq!(scopes, vec![EMPTY_EXPR_ID, id]);
}

/// Documented limitation: a peer that has not processed our `UndeclareKeyExpr` yet can still
/// address us with the released id. Before the id is reused that message finds no mapping and is
/// dropped; once the id is reused it resolves to the new key. Reuse needs the minimum age after
/// the release was sent; the message itself needs no delay.
#[test]
fn limitation_late_receiver_message_after_release_is_dropped_then_misresolved_after_reuse() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    session.declare_subscriber(None, 0, "**");
    map_then_release_holder(&session, "old/key");
    let id = local_id(router, "old/key").unwrap();
    super::expr_id::exhaust_expr_ids(router);
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);

    router.put(receiver(id), b"for old/key".to_vec());
    let after_release = session.recorder().pushes().len();
    advance(router, EXPR_ID_MIN_AGE);
    session.declare_token(None, 1, "new/key");
    router.put(receiver(id), b"for old/key".to_vec());

    assert_eq!(after_release, 0);
    let delivered = session.recorder().pushes().pop().unwrap();
    assert_eq!(delivered.wire_expr.suffix, "new/key");
}

/// A message routed through two routers, each of which declared an id for its key to the next:
/// the shape of a robot, whose inner router forwards to a bridge router that forwards to the
/// cloud. Each test lets one hop's Control lane overtake the data sent before it.
mod chain {
    use super::*;
    use crate::net::tests::regions::{Connection, EstablishedConnection};

    const KEY: &str = "rob/x";

    struct Chain {
        routers: [Harness; 3],
        /// Router 0 to router 1, and router 1 to router 2.
        hops: [EstablishedConnection; 2],
        publisher: MockFace,
        subscriber: MockFace,
    }

    fn router() -> Harness {
        HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::Local])
            .manual_tree_computation(true)
            .build()
    }

    fn connect(a: &Harness, b: &Harness) -> EstablishedConnection {
        Connection {
            a,
            b,
            a2b: FaceDef::default().mode(WhatAmI::Router),
            b2a: FaceDef::default().mode(WhatAmI::Router),
        }
        .establish()
    }

    impl Chain {
        fn new() -> Self {
            try_init_tracing_subscriber();
            let routers = [router(), router(), router()];
            let hops = [
                connect(&routers[0], &routers[1]),
                connect(&routers[1], &routers[2]),
            ];
            let publisher = routers[0].new_session();
            let subscriber = routers[2].new_session();
            let mut chain = Self {
                routers,
                hops,
                publisher,
                subscriber,
            };
            chain.settle();
            chain.subscriber.declare_subscriber(None, 1, "rob/**");
            chain.settle();
            chain
        }

        /// Forwards every pending message in order and computes the trees until all is quiet.
        fn settle(&mut self) {
            for _ in 0..4 {
                self.hops.iter_mut().for_each(EstablishedConnection::bi_fwd);
                self.routers.iter().for_each(Harness::compute_trees);
            }
            self.hops.iter_mut().for_each(EstablishedConnection::bi_fwd);
        }

        /// The id router `hop` declared to the next router for [`KEY`], if any.
        fn id(&self, hop: usize) -> Option<ExprId> {
            local_id(&self.hops[hop].a2b, KEY)
        }

        fn delivered(&self) -> Vec<Vec<u8>> {
            self.subscriber
                .recorder()
                .pushes()
                .into_iter()
                .map(|p| match p.payload {
                    zenoh_protocol::zenoh::PushBody::Put(put) => put.payload.contiguous().to_vec(),
                    _ => Vec::new(),
                })
                .collect()
        }

        /// Puts once on [`KEY`] while a token holds it, then removes the token.
        fn put_then_drop_holder(&self, payload: u8) {
            self.publisher.declare_token(None, 1, KEY);
            // the token reaches both routers, which declare their ids to the next hop
            self.publisher.put(KEY, vec![payload]);
            self.publisher.undeclare_token(1);
        }

        /// Ages the ids on routers 0 and 1, lets an unrelated cleanup examine them on each and
        /// forwards what follows.
        fn age_and_settle(&mut self) {
            for router in &self.routers[..2] {
                let session = router.new_session();
                age_then_unrelated_cleanups(&session, 2);
            }
            self.settle();
        }
    }

    #[test]
    fn should_deliver_a_put_whose_first_hop_carries_the_release_ahead_of_it() {
        let mut chain = Chain::new();
        chain.publisher.declare_token(None, 2, KEY);
        chain.settle();
        let ids = [chain.id(0), chain.id(1)];

        chain.publisher.put(KEY, vec![1]);
        chain.publisher.undeclare_token(2);
        chain.hops[0].fwd_declares_first();
        chain.settle();

        assert!(ids.iter().all(Option::is_some), "ids {ids:?}");
        assert_eq!(chain.delivered(), vec![vec![1]]);
    }

    #[test]
    fn should_deliver_a_put_whose_second_hop_carries_the_release_ahead_of_it() {
        let mut chain = Chain::new();
        chain.publisher.declare_token(None, 2, KEY);
        chain.settle();
        let ids = [chain.id(0), chain.id(1)];

        chain.publisher.put(KEY, vec![1]);
        chain.publisher.undeclare_token(2);
        chain.hops[0].fwd(); // the put reaches router 1, then the token's removal
        chain.hops[1].fwd_declares_first();
        chain.settle();

        assert!(ids.iter().all(Option::is_some), "ids {ids:?}");
        assert_eq!(chain.delivered(), vec![vec![1]]);
    }

    #[test]
    fn should_release_on_both_hops_after_the_min_age_and_keep_delivering() {
        let mut chain = Chain::new();
        chain.put_then_drop_holder(1);
        chain.settle();
        let ids = [chain.id(0).unwrap(), chain.id(1).unwrap()];

        // router 1 releases once router 0's release has removed its own declared holder
        chain.age_and_settle();
        chain.age_and_settle();
        let released = [
            undeclared_ids(&chain.hops[0].a2b),
            undeclared_ids(&chain.hops[1].a2b),
        ];
        chain.put_then_drop_holder(2);
        chain.hops[0].fwd_declares_first();
        chain.settle();
        chain.hops[1].fwd_declares_first();
        chain.settle();

        assert!(released[0].contains(&ids[0]), "{released:?}");
        assert!(released[1].contains(&ids[1]), "{released:?}");
        assert_eq!(chain.delivered(), vec![vec![1], vec![2]]);
    }
}

fn has_queryable_on(h: &Harness, key: &str) -> bool {
    h.gateway
        .tables
        .tables
        .read()
        .unwrap()
        .sourced_queryables()
        .keys()
        .any(|r| r.expr() == key)
}

fn remote_id(face: &MockFace, key: &str) -> Option<ExprId> {
    let _tables = zread!(face.face.tables.tables);
    face.face
        .state
        .remote_mappings
        .iter()
        .find(|(_, res)| res.expr() == key)
        .map(|(id, _)| *id)
}

/// The (scope, suffix, mapping) of every subscriber, queryable and token declared to `face`.
fn declared_keys(face: &MockFace) -> Vec<(ExprId, String, Mapping)> {
    let r = face.recorder();
    r.subscribers()
        .into_iter()
        .map(|d| d.wire_expr)
        .chain(r.queryables().into_iter().map(|d| d.wire_expr))
        .chain(r.tokens().into_iter().map(|d| d.wire_expr))
        .map(|w| (w.scope, w.suffix.to_string(), w.mapping))
        .collect()
}

/// The peer declared `a/b` to us as its id 5 and we have no id for it: our declarations of `a/b`
/// to that peer carry the full key. Not its id 5, which it may release while our declaration is
/// in flight, and no new id of ours (no `DeclareKeyExpr`), which its mapping would pin.
#[test]
fn should_declare_with_the_full_key_a_key_only_the_peer_has_an_id_for() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    router.declare_keyexpr(None, 5, "a/b");
    router.recorder().clear();

    session.declare_subscriber(None, 1, "a/b");
    session.declare_queryable(None, 2, "a/b", QueryableInfoType::DEFAULT);
    session.declare_token(None, 3, "a/b");

    let full = (EMPTY_EXPR_ID, "a/b".to_string(), Mapping::Sender);
    assert_eq!(
        declared_keys(router),
        vec![full.clone(), full.clone(), full]
    );
    assert_eq!(
        router.recorder().keyexpr_mappings(),
        Vec::<(ExprId, Option<String>)>::new()
    );
    assert_eq!(local_id(router, "a/b"), None);
}

/// We had our own id for `a/b` before the peer declared it too: we keep using our id.
#[test]
fn should_keep_our_own_id_when_the_peer_declares_the_key_after_us() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    session.declare_subscriber(None, 1, "a/b");
    let ours = local_id(router, "a/b").unwrap();
    router.declare_keyexpr(None, 5, "a/b");
    router.recorder().clear();

    session.declare_queryable(None, 2, "a/b", QueryableInfoType::DEFAULT);

    assert_eq!(
        declared_keys(router),
        vec![(ours, String::new(), Mapping::Sender)]
    );
}

/// A holder move between two routers X and Y with the link up: X's session declares `k/a`
/// (X maps it to Y), the holder moves to Y (Y declares `k/a` to X while it holds X's id), then
/// both withdraw. Once the ids have aged, both ends have released every mapping of `k/a`:
/// neither end's mapping may keep the other's id alive.
#[test]
fn should_release_both_ends_after_a_holder_move_and_both_withdrawals() {
    use crate::net::tests::regions::Connection;
    const KEY: &str = "k/a";
    try_init_tracing_subscriber();
    let router = || {
        HarnessBuilder::new()
            .mode(WhatAmI::Router)
            .subregions([Region::Local])
            .build()
    };
    let (x, y) = (router(), router());
    let (xs, ys) = (x.new_session(), y.new_session());
    let mut xy = Connection {
        a: &x,
        b: &y,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    xy.bi_fwd();

    xs.declare_queryable(None, 1, KEY, QueryableInfoType::DEFAULT);
    xy.bi_fwd();
    assert!(local_id(&xy.a2b, KEY).is_some());
    assert!(remote_id(&xy.b2a, KEY).is_some());
    ys.declare_queryable(None, 1, KEY, QueryableInfoType::DEFAULT);
    xy.bi_fwd();
    xs.undeclare_queryable(1);
    xy.bi_fwd();
    ys.undeclare_queryable(1);
    xy.bi_fwd();
    for _ in 0..4 {
        advance(&xy.a2b, EXPR_ID_MIN_AGE);
        advance(&xy.b2a, EXPR_ID_MIN_AGE);
        reclaim_all(&xy.a2b);
        reclaim_all(&xy.b2a);
        xy.bi_fwd();
    }

    assert_eq!(
        (
            local_id(&xy.a2b, KEY),
            remote_id(&xy.a2b, KEY),
            local_id(&xy.b2a, KEY),
            remote_id(&xy.b2a, KEY)
        ),
        (None, None, None, None)
    );
}

/// Documented limitation (receiver side, the reproducer of the per-router loss): a declaration
/// addressed by an id we released while it was in flight is dropped. Our senders no longer
/// address a peer by its id (see above); a peer running an older build still can.
#[test]
fn limitation_a_declaration_addressed_by_an_id_we_released_in_flight_is_dropped() {
    let (peer, routers, session) = peer_with_router_faces(1);
    let router = &routers[0];
    map_then_release_holder(&session, "a/b");
    let id = local_id(router, "a/b").unwrap();
    advance(router, EXPR_ID_MIN_AGE);
    reclaim_turn(router);
    assert_eq!(undeclared_ids(router), vec![id]);

    router.declare_queryable(None, 0, receiver(id), QueryableInfoType::DEFAULT);

    assert!(!has_queryable_on(&peer, "a/b"));
}

/// Device shape: the S100 router with the X5 as a peer in its south region. The X5 declared `a/b`
/// to the router as its id 5 and asked for declarations under `a/**`; the router has no id of its
/// own for `a/b`, so its declarations of `a/b` to the X5 carry the full key: never the X5's id 5,
/// and no new id of the router's.
#[test]
fn should_declare_to_a_south_peer_with_the_full_key_a_key_only_the_peer_has_an_id_for() {
    try_init_tracing_subscriber();
    let router = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local, Region::default_south(WhatAmI::Peer)])
        .build();
    let x5 = router.new_face(
        FaceDef::default()
            .mode(WhatAmI::Peer)
            .region(Region::default_south(WhatAmI::Peer)),
    );
    x5.declare_keyexpr(None, 5, "a/b");
    x5.interest(1, InterestMode::Future, InterestOptions::ALL, "a/**");
    x5.recorder().clear();
    let session = router.new_session();

    session.declare_subscriber(None, 1, "a/b");
    session.declare_queryable(None, 2, "a/b", QueryableInfoType::DEFAULT);
    session.declare_token(None, 3, "a/b");

    let full = (EMPTY_EXPR_ID, "a/b".to_string(), Mapping::Sender);
    assert_eq!(declared_keys(&x5), vec![full.clone(), full.clone(), full]);
    assert_eq!(local_id(&x5, "a/b"), None);
}
