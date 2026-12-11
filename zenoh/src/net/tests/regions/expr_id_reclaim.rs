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
//! sleeps, except to wait for the timeout or rejection task of a pending interest.

use std::{
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use zenoh_buffers::buffer::SplitBuffer;
use zenoh_core::{zread, zwrite};
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, WireExpr, EMPTY_EXPR_ID},
    network::{
        declare::queryable::ext::QueryableInfoType,
        interest::{InterestId, InterestMode, InterestOptions},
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
fn should_release_a_parent_id_once_a_closed_face_that_aliased_its_unmapped_child_twice_is_gone() {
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
    let session = router.new_session();
    session.declare_token(None, 0, "a/b");
    let id = local_id(&mapped, "a/b").unwrap();
    other.declare_keyexpr(None, 1, "a/b/c");
    other.declare_keyexpr(None, 2, "a/b/c");
    session.undeclare_token(0);
    age_then_unrelated_cleanups(&session, 2);
    let while_the_child_exists = local_id(&mapped, "a/b");

    other
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();
    let child = Resource::get_resource(&root(&session), "a/b/c");
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    // the child had no id of ours: it is unlinked by the close, its parent queued then released
    assert_eq!(while_the_child_exists, Some(id));
    assert!(child.is_none());
    assert_eq!(undeclared_ids(&mapped), vec![id]);
    assert_eq!(local_id(&mapped, "a/b"), None);
}

#[test]
fn should_keep_the_mapped_ancestor_of_a_closed_face_s_sibling_keys_as_before() {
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
    let session = router.new_session();
    map_then_release_holder(&session, "a");
    let id = local_id(&mapped, "a").unwrap();
    other.declare_keyexpr(None, 1, "a/b/c");
    other.declare_keyexpr(None, 2, "a/b/d");
    age_then_unrelated_cleanups(&session, 2);

    other
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    // one id per key: the close unlinks both children but, as before this change, keeps their
    // parent `a/b` until all of them were cleaned, so `a` keeps a child and its id
    let root = root(&session);
    assert!(Resource::get_resource(&root, "a/b/c").is_none());
    assert!(Resource::get_resource(&root, "a/b/d").is_none());
    assert!(Resource::get_resource(&root, "a/b").is_some());
    assert_eq!(undeclared_ids(&mapped), Vec::<ExprId>::new());
    assert_eq!(local_id(&mapped, "a"), Some(id));
}

/// A client node and the router face north of it, which records what the client sends.
fn client_with_north_face() -> (Harness, MockFace, MockFace) {
    let client = Harness::new_client();
    let north = client.new_face(
        FaceDef::default()
            .region(Region::North)
            .remote_bound(Bound::South)
            .mode(WhatAmI::Router),
    );
    let session = client.new_session();
    (client, north, session)
}

/// The id of the interest `north` was sent last.
fn forwarded_interest_id(north: &MockFace) -> InterestId {
    north
        .recorder()
        .interests()
        .last()
        .expect("the interest is forwarded")
        .id
}

/// Forwards a current token interest for `x/y` from `session` to `north`. Returns the id our node
/// declared to `north` for `x/y` and the id of the forwarded interest.
fn forward_current_interest(north: &MockFace, session: &MockFace) -> (ExprId, InterestId) {
    session.interest(1, InterestMode::Current, InterestOptions::TOKENS, "x/y");
    let id = local_id(north, "x/y").expect("the interest is forwarded with an id");
    (id, forwarded_interest_id(north))
}

/// Waits for the timeout or rejection task of a pending current interest to answer `session`.
fn wait_for_declare_final(session: &MockFace) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while session.recorder().declare_finals().is_empty() {
        assert!(
            Instant::now() < deadline,
            "no DeclareFinal for the interest"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The reply to a pending current interest comes after aged examinations and addresses this node
/// with the id the interest was forwarded with: the id is kept while the interest is pending, the
/// reply resolves, and the id is released after the reply-side final.
fn assert_a_late_reply_resolves_then_the_id_is_released(north: &MockFace, session: &MockFace) {
    let (id, interest) = forward_current_interest(north, session);
    age_then_unrelated_cleanups(session, 2);
    age_then_unrelated_cleanups(session, 2);
    let while_pending = (local_id(north, "x/y"), undeclared_ids(north).contains(&id));

    north.declare_token(Some(interest), 7, receiver(id));
    north.declare_final(interest);
    let answered = (
        session.recorder().tokens().len(),
        session.recorder().declare_finals().len(),
    );
    age_then_unrelated_cleanups(session, 2);
    age_then_unrelated_cleanups(session, 2);

    assert_eq!(while_pending, (Some(id), false));
    assert_eq!(answered, (1, 1));
    assert!(undeclared_ids(north).contains(&id));
    assert_eq!(local_id(north, "x/y"), None);
}

#[test]
fn should_resolve_a_late_reply_to_a_current_interest_a_client_forwarded() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    assert_a_late_reply_resolves_then_the_id_is_released(&north, &session);
}

#[test]
fn should_resolve_a_late_reply_to_a_current_interest_a_peer_forwarded() {
    let (_peer, routers, session) = peer_with_router_faces(1);
    assert_a_late_reply_resolves_then_the_id_is_released(&routers[0], &session);
}

#[test]
fn should_release_an_id_that_only_a_forwarded_current_interest_allocated_after_its_final() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    let (id, interest) = forward_current_interest(&north, &session);

    north.declare_final(interest);
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
}

#[test]
fn should_release_an_id_that_only_a_forwarded_current_interest_allocated_after_its_timeout() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    zwrite!(session.face.tables.tables).data.interests_timeout = Duration::from_millis(100);
    let (id, _) = forward_current_interest(&north, &session);

    wait_for_declare_final(&session);
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
}

#[test]
fn should_release_an_id_that_only_a_forwarded_current_interest_allocated_after_its_rejection() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    // far beyond the wait for the DeclareFinal: only the rejection can end the interest in time
    zwrite!(session.face.tables.tables).data.interests_timeout = Duration::from_secs(600);
    let (id, interest) = forward_current_interest(&north, &session);

    north.face.reject_interest(interest);
    wait_for_declare_final(&session);
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
}

/// Ends the timer tasks of the current interests pending on `face`, so that its close ends them
/// itself. Otherwise the close cancels both tokens of each task, and either the task or the close
/// may end the interest.
fn stop_interest_timers(face: &MockFace) {
    {
        let _tables = zread!(face.face.tables.tables);
        for interest in face.face.state.pending_current_interests.values() {
            interest.cancellation_token.cancel();
        }
    }
    std::thread::sleep(Duration::from_millis(100));
}

#[test]
fn should_unlink_the_key_of_a_current_interest_pending_on_a_face_that_closes() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    forward_current_interest(&north, &session);
    stop_interest_timers(&north);

    north
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();

    assert_eq!(session.recorder().declare_finals().len(), 1);
    assert!(Resource::get_resource(&root(&session), "x/y").is_none());
}

/// Whether `face` still waits for the reply to a current interest it forwarded.
fn has_pending_current_interests(face: &MockFace) -> bool {
    let _tables = zread!(face.face.tables.tables);
    !face.face.state.pending_current_interests.is_empty()
}

#[test]
fn should_release_the_id_of_a_current_interest_whose_requester_closed_once_it_timed_out() {
    try_init_tracing_subscriber();
    let (client, north, session) = client_with_north_face();
    zwrite!(session.face.tables.tables).data.interests_timeout = Duration::from_millis(200);
    let (id, _) = forward_current_interest(&north, &session);

    session.face.send_close(); // no `Interest::Final`
    let after_the_close = has_pending_current_interests(&north);
    let deadline = Instant::now() + Duration::from_secs(10);
    while has_pending_current_interests(&north) {
        assert!(Instant::now() < deadline, "the interest did not time out");
        std::thread::sleep(Duration::from_millis(10));
    }
    let other = client.new_session();
    age_then_unrelated_cleanups(&other, 2);
    age_then_unrelated_cleanups(&other, 2);

    // the close of the requester does not end the forwarded interest: its timeout does
    assert!(after_the_close);
    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
}

/// Known gap, older than the release of ids: a requester that closes without the `Final` of its
/// current-future interest leaves the future interest forwarded north, which keeps its key and
/// id for as long as the north face is open. This records that behaviour; ending a closing
/// face's interests as its `Final` would is a separate change.
#[test]
fn should_keep_the_forwarded_future_interest_of_a_requester_that_closed_without_its_final() {
    try_init_tracing_subscriber();
    let (client, north, session) = client_with_north_face();
    session.interest(
        1,
        InterestMode::CurrentFuture,
        InterestOptions::TOKENS,
        "x/y",
    );
    let id = local_id(&north, "x/y").expect("the interest is forwarded with an id");
    north.declare_final(forwarded_interest_id(&north));

    session.face.send_close(); // no `Interest::Final`
    let other = client.new_session();
    age_then_unrelated_cleanups(&other, 2);
    age_then_unrelated_cleanups(&other, 2);

    assert!(north
        .recorder()
        .interests()
        .iter()
        .all(|interest| interest.mode != InterestMode::Final));
    assert!(!undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), Some(id));
}

#[test]
fn should_unlink_the_key_of_a_current_interest_resolved_without_forwarding() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let client = client_face(&router);

    client.interest(1, InterestMode::Current, InterestOptions::TOKENS, "q/r/s");

    assert_eq!(client.recorder().declare_finals().len(), 1);
    assert!(Resource::get_resource(&root(&client), "q/r/s").is_none());
}

#[test]
fn should_release_a_mapped_prefix_once_a_face_with_two_pending_wildcard_interests_closed() {
    let (_peer, routers, session) = peer_with_router_faces(2);
    map_then_release_holder(&session, "a/b");
    session.interest(1, InterestMode::Current, InterestOptions::TOKENS, "a/b/*/c");
    session.interest(2, InterestMode::Current, InterestOptions::TOKENS, "a/b/*/d");
    let (closing, surviving) = if routers[0].recorder().interests().len() == 2 {
        (&routers[0], &routers[1])
    } else {
        (&routers[1], &routers[0])
    };
    assert_eq!(closing.recorder().interests().len(), 2);
    let id = local_id(surviving, "a/b").unwrap();
    stop_interest_timers(closing);

    closing
        .demux
        .as_ref()
        .expect("a face of the harness has a DeMux")
        .closed();
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    // both pending interests ended with the face: the wildcard keys and `a/b/*` are unlinked, and
    // `a/b`, mapped only on the surviving face, is released there
    let root = root(&session);
    assert!(Resource::get_resource(&root, "a/b/*").is_none());
    assert!(undeclared_ids(surviving).contains(&id));
    assert_eq!(local_id(surviving, "a/b"), None);
}

#[test]
fn should_keep_the_id_of_a_current_future_interest_withdrawn_before_its_reply() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    session.interest(
        1,
        InterestMode::CurrentFuture,
        InterestOptions::TOKENS,
        "x/y",
    );
    let id = local_id(&north, "x/y").expect("the interest is forwarded with an id");
    let interest = forwarded_interest_id(&north);

    session.interest(1, InterestMode::Final, InterestOptions::empty(), "x/y");
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);
    let while_pending = (
        local_id(&north, "x/y"),
        undeclared_ids(&north).contains(&id),
    );
    north.declare_token(Some(interest), 7, receiver(id));
    north.declare_final(interest);
    let answered = session.recorder().tokens().len();
    // the reply of a current-future interest is registered as a token of `north`
    north.undeclare_token(7);
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert_eq!(while_pending, (Some(id), false));
    assert_eq!(answered, 1);
    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
}

#[test]
fn should_release_an_id_that_only_a_forwarded_future_interest_allocated_after_its_final() {
    try_init_tracing_subscriber();
    let (_client, north, session) = client_with_north_face();
    session.interest(1, InterestMode::Future, InterestOptions::TOKENS, "x/y");
    let id = local_id(&north, "x/y").expect("the interest is forwarded with an id");
    age_then_unrelated_cleanups(&session, 2);
    let while_the_interest_lives = local_id(&north, "x/y");

    session.interest(1, InterestMode::Final, InterestOptions::empty(), "x/y");
    age_then_unrelated_cleanups(&session, 2);
    age_then_unrelated_cleanups(&session, 2);

    assert_eq!(while_the_interest_lives, Some(id));
    assert!(undeclared_ids(&north).contains(&id));
    assert_eq!(local_id(&north, "x/y"), None);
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
