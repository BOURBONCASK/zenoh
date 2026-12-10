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

use zenoh_core::zread;
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, WireExpr, EMPTY_EXPR_ID},
    network::{
        declare::queryable::ext::QueryableInfoType, response, Mapping, Response, ResponseFinal,
    },
    zenoh::{query::ConsolidationMode, Put, Reply, ResponseBody},
};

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
