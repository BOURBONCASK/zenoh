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

//! Tests that a closed face leaves nothing of itself in the routing tables.
//!
//! A [`FaceContext`](crate::net::routing::dispatcher::resource::FaceContext) holds its face
//! strongly, so a context left in a resource that other faces keep alive keeps the closed face,
//! and everything the face owns (its transport statistics among others), for as long as the
//! resource lives.

use std::sync::{Arc, Weak};

use zenoh_core::zread;
use zenoh_protocol::{
    core::{Bound, ExprId, Region, WhatAmI, WireExpr},
    network::{
        declare::queryable::ext::QueryableInfoType,
        interest::{InterestMode, InterestOptions},
        response, Mapping, Response, ResponseFinal,
    },
    zenoh::{put::Put, reply::Reply, ConsolidationMode, PushBody, ResponseBody},
};

use super::{try_init_tracing_subscriber, FaceDef, Harness, HarnessBuilder, MockFace};
use crate::net::{
    primitives::Primitives,
    routing::dispatcher::{face::FaceState, resource::Resource},
};

const KEY: &str = "shared/key";

#[derive(Clone, Copy, Debug)]
enum Entity {
    Subscriber,
    Queryable,
    Token,
}

const ENTITIES: [Entity; 3] = [Entity::Subscriber, Entity::Queryable, Entity::Token];

impl Entity {
    fn declare(self, face: &MockFace, id: u32, key: &str) {
        let key = key.to_string();
        match self {
            Entity::Subscriber => face.declare_subscriber(None, id, key),
            Entity::Queryable => face.declare_queryable(None, id, key, QueryableInfoType::DEFAULT),
            Entity::Token => face.declare_token(None, id, key),
        }
    }

    fn undeclare(self, face: &MockFace, id: u32) {
        match self {
            Entity::Subscriber => face.undeclare_subscriber(id),
            Entity::Queryable => face.undeclare_queryable(id),
            Entity::Token => face.undeclare_token(id),
        }
    }
}

fn client(router: &Harness) -> MockFace {
    router.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    )
}

fn peer(router: &Harness) -> MockFace {
    router.new_face(
        FaceDef::default()
            .mode(WhatAmI::Peer)
            .region(Region::default_south(WhatAmI::Peer)),
    )
}

/// Closes `face` as its transport does and drops the test's handles on it; returns what is left.
fn close(face: MockFace) -> (usize, Weak<FaceState>) {
    let id = face.face.state.id;
    let state = Arc::downgrade(&face.face.state);
    face.face.send_close();
    drop(face);
    (id, state)
}

/// Ids of the faces that have a context in the resource of `key`, or `None` without resource.
fn contexts(router: &Harness, key: &str) -> Option<Vec<usize>> {
    let tables = zread!(router.gateway.tables.tables);
    let res = Resource::get_resource(tables.data._get_root(), key)?;
    let mut ids: Vec<usize> = res.face_ctxs.values().map(|ctx| ctx.face.id).collect();
    ids.sort_unstable();
    Some(ids)
}

fn resource_count(router: &Harness) -> usize {
    fn count(res: &Arc<Resource>) -> usize {
        1 + res.children.iter().map(|c| count(c)).sum::<usize>()
    }
    count(zread!(router.gateway.tables.tables).data._get_root())
}

fn assert_released(router: &Harness, key: &str, (id, state): &(usize, Weak<FaceState>)) {
    let contexts = contexts(router, key);
    assert!(
        !contexts.as_ref().is_some_and(|c| c.contains(id)),
        "the closed face {id} still has a context in {key}: {contexts:?}"
    );
    assert!(
        state.upgrade().is_none(),
        "the closed face {id} is still referenced ({} strong references)",
        state.strong_count()
    );
}

/// A face that closes while another face still owns an entity on the same key leaves no context
/// in the resource, and nothing references it any more.
#[test]
fn closed_face_is_released_while_another_face_owns_the_key() {
    try_init_tracing_subscriber();
    for entity in ENTITIES {
        let router = Harness::new_router();
        let owner = client(&router);
        entity.declare(&owner, 1, KEY);
        let short = client(&router);
        entity.declare(&short, 1, KEY);

        let closed = close(short);

        assert_released(&router, KEY, &closed);
        assert_eq!(
            contexts(&router, KEY),
            Some(vec![owner.face.state.id]),
            "{entity:?}: the remaining owner must keep its context"
        );
    }
}

/// Same, when the face undeclared its entity before it closed (as a session that drops its
/// subscriber before it closes does).
#[test]
fn closed_face_is_released_after_undeclaring_while_another_face_owns_the_key() {
    try_init_tracing_subscriber();
    for entity in ENTITIES {
        let router = Harness::new_router();
        let owner = client(&router);
        entity.declare(&owner, 1, KEY);
        let short = client(&router);
        entity.declare(&short, 1, KEY);
        entity.undeclare(&short, 1);

        let closed = close(short);

        assert_released(&router, KEY, &closed);
        assert_eq!(contexts(&router, KEY), Some(vec![owner.face.state.id]));
    }
}

/// Same, for a face that mapped the key expression to an id and released the id before closing.
#[test]
fn closed_face_is_released_after_unmapping_a_key_another_face_owns() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let owner = client(&router);
    owner.declare_subscriber(None, 1, KEY);
    let short = client(&router);
    short.declare_keyexpr(None, 7, KEY);
    short.undeclare_keyexpr(7);

    let closed = close(short);

    assert_released(&router, KEY, &closed);
}

/// A router with an interceptor on every face (downsampling that lets everything through), whose
/// caches live in the faces' contexts.
fn router_with_interceptors() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local, Region::default_south(WhatAmI::Client)])
        .config(
            "downsampling",
            r#"[{ flows: ["ingress", "egress"], messages: ["put"], rules: [{ key_expr: "shared/**", freq: 1000000000.0 }] }]"#,
        )
        .build()
}

/// Same as the previous tests with an interceptor on every face, whose caches live in the
/// contexts that are removed.
#[test]
fn closed_face_is_released_with_interceptors() {
    try_init_tracing_subscriber();
    let router = router_with_interceptors();
    let owner = client(&router);
    owner.declare_subscriber(None, 1, KEY);
    let short = client(&router);
    short.declare_keyexpr(None, 7, KEY);
    short.declare_subscriber(None, 1, KEY);
    short.put(KEY.to_string(), vec![1]);
    short.undeclare_subscriber(1);
    short.undeclare_keyexpr(7);
    short.put(KEY.to_string(), vec![2]);

    let closed = close(short);

    assert_released(&router, KEY, &closed);
    assert_eq!(owner.recorder().pushes().len(), 2);
}

/// The id that the context of face `id` in the resource of `key` records for the face's own
/// mapping of the key, or `None` without context.
fn remote_expr_id(router: &Harness, key: &str, id: usize) -> Option<Option<ExprId>> {
    let tables = zread!(router.gateway.tables.tables);
    let res = Resource::get_resource(tables.data._get_root(), key)?;
    let ctx = res.face_ctxs.get(&id)?;
    Some(ctx.remote_expr_id)
}

/// A face may map one key expression under several ids. Releasing one of them must leave the face's
/// context in place while another id still maps the key (data sent with that id is intercepted,
/// and its release updates the interceptors' caches in the context); releasing the last one, or
/// closing, then releases the face.
#[test_case::test_case(7, 8, false; "release 7 then 8")]
#[test_case::test_case(8, 7, false; "release 8 then 7")]
#[test_case::test_case(7, 8, true; "release 7 then close")]
#[test_case::test_case(8, 7, true; "release 8 then close")]
fn key_mapped_under_two_ids_keeps_its_context_until_both_are_released(
    first: ExprId,
    second: ExprId,
    then_close: bool,
) {
    try_init_tracing_subscriber();
    let router = router_with_interceptors();
    let owner = client(&router);
    owner.declare_subscriber(None, 1, KEY);
    let short = client(&router);
    let short_id = short.face.state.id;
    short.declare_keyexpr(None, 7, KEY);
    short.declare_keyexpr(None, 8, KEY);

    short.undeclare_keyexpr(first);
    let kept = remote_expr_id(&router, KEY, short_id);
    short.put(
        WireExpr {
            scope: second,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
        vec![1],
    );
    if !then_close {
        short.undeclare_keyexpr(second);
        assert_eq!(remote_expr_id(&router, KEY, short_id), None);
    }
    let closed = close(short);

    assert_eq!(
        kept,
        Some(Some(second)),
        "after releasing {first}, the context must stay and record {second}, which still maps the key"
    );
    assert_eq!(owner.recorder().pushes().len(), 1);
    assert_released(&router, KEY, &closed);
    assert_eq!(contexts(&router, KEY), Some(vec![owner.face.state.id]));
}

/// The finalization flags of an interest sent to an open face live in the face's context in the
/// interest's resource. The context stays while the interest exists, pending (its flag is set when
/// the face finalizes it) or finalized, and goes with the interest.
#[test_case::test_matrix([WhatAmI::Client, WhatAmI::Peer])]
fn interest_flags_survive_the_removal_of_entities_on_an_open_face(mode: WhatAmI) {
    try_init_tracing_subscriber();
    const WILD: &str = "shared/**";
    let south = Region::default_south(WhatAmI::Client);
    let gateway = HarnessBuilder::new().mode(mode).subregions([south]).build();
    let north = gateway.new_face(FaceDef::default().remote_bound(Bound::South));
    let north_id = north.face.state.id;
    let session = gateway.new_face(FaceDef::default().mode(WhatAmI::Client).region(south));
    let flags = || {
        let tables = zread!(gateway.gateway.tables.tables);
        let res = Resource::get_resource(tables.data._get_root(), WILD)?;
        let ctx = res.face_ctxs.get(&north_id)?;
        Some(ctx.subscriber_interest_finalized)
    };

    session.interest(
        42,
        InterestMode::CurrentFuture,
        InterestOptions::SUBSCRIBERS,
        WILD,
    );
    let interest_id = north
        .recorder()
        .interests()
        .iter()
        .rev()
        .find(|i| i.wire_expr.is_some() && i.options.subscribers())
        .expect("the interest is sent north")
        .id;
    north.declare_subscriber(Some(interest_id), 1, WILD);
    north.undeclare_subscriber(1);
    assert_eq!(
        flags(),
        Some(false),
        "the pending interest must keep the context"
    );

    north.declare_final(interest_id);
    assert_eq!(
        flags(),
        Some(true),
        "the finalized flag is set in the kept context"
    );

    north.declare_subscriber(None, 2, WILD);
    north.undeclare_subscriber(2);
    assert_eq!(
        flags(),
        Some(true),
        "the finalized interest must keep the context and its flag"
    );

    session.interest_wildcard(42, InterestMode::Final, InterestOptions::SUBSCRIBERS);
    assert_eq!(
        flags(),
        None,
        "once the interest is gone, the context records nothing"
    );
}

/// A query in flight from a face whose context in the queried resource has been removed (it
/// released the key's mapping that it sent the query with) is still answered.
#[test]
fn query_in_flight_is_answered_after_its_source_releases_the_key() {
    try_init_tracing_subscriber();
    let router = router_with_interceptors();
    let owner = client(&router);
    owner.declare_queryable(None, 1, KEY, QueryableInfoType::DEFAULT);
    let short = client(&router);
    let short_id = short.face.state.id;
    short.declare_keyexpr(None, 7, KEY);
    short.query(
        1,
        WireExpr {
            scope: 7,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
    );
    let rid = owner
        .recorder()
        .requests()
        .first()
        .expect("query routed")
        .id;

    short.undeclare_keyexpr(7);
    assert_eq!(remote_expr_id(&router, KEY, short_id), None);

    owner.face.send_response(&mut Response {
        rid,
        wire_expr: KEY.into(),
        payload: ResponseBody::Reply(Reply {
            consolidation: ConsolidationMode::None,
            ext_unknown: vec![],
            payload: PushBody::Put(Put::default()),
        }),
        ext_qos: response::ext::QoSType::DEFAULT,
        ext_tstamp: None,
        ext_respid: None,
        ext_ts_stack: None,
    });
    owner.face.send_response_final(&mut ResponseFinal {
        rid,
        ext_qos: response::ext::QoSType::DEFAULT,
        ext_tstamp: None,
    });

    let responses = short.recorder().responses();
    assert_eq!(responses.len(), 1);
    assert_eq!(
        (
            responses[0].wire_expr.scope,
            responses[0].wire_expr.suffix.as_ref()
        ),
        (0, KEY)
    );
    assert_eq!(short.recorder().response_finals().len(), 1);
    assert_released(&router, KEY, &close(short));
}

/// A face that closes as the last owner of a key releases the key, and itself (unchanged
/// behaviour, kept as a guard).
#[test]
fn closed_face_is_released_as_the_last_owner_of_the_key() {
    try_init_tracing_subscriber();
    for entity in ENTITIES {
        let router = Harness::new_router();
        let short = client(&router);
        entity.declare(&short, 1, KEY);

        let closed = close(short);

        assert_released(&router, KEY, &closed);
        assert_eq!(contexts(&router, KEY), None, "{entity:?}");
    }
}

/// Many short sessions on keys that a persistent session owns: what the router retains does not
/// grow with the number of sessions.
#[test]
fn closed_faces_do_not_accumulate() {
    try_init_tracing_subscriber();
    const SESSIONS: usize = 500;
    let router = Harness::new_router();
    let owner = client(&router);
    for (id, entity) in (1..).zip(ENTITIES) {
        entity.declare(&owner, id, KEY);
    }
    let baseline = resource_count(&router);

    let mut closed = Vec::with_capacity(SESSIONS);
    for i in 0..SESSIONS {
        let short = client(&router);
        for (id, entity) in (1..).zip(ENTITIES) {
            entity.declare(&short, id, KEY);
            // a key of its own, as a session's liveliness token
            entity.declare(&short, id + 10, &format!("own/{i}/{id}"));
        }
        if i % 2 == 0 {
            // half of them undeclare what they declared on the shared key before closing
            for (id, entity) in (1..).zip(ENTITIES) {
                entity.undeclare(&short, id);
            }
        }
        closed.push(close(short));
    }

    let alive = closed.iter().filter(|(_, s)| s.upgrade().is_some()).count();
    assert_eq!(
        alive, 0,
        "{alive} of {SESSIONS} closed faces are still referenced"
    );
    assert_eq!(contexts(&router, KEY), Some(vec![owner.face.state.id]));
    assert_eq!(resource_count(&router), baseline);
}

/// What depends on the remaining owner is unchanged: data and queries still reach it, and a
/// peer that is left as the only owner of a subscription is told that the router's subscription,
/// which it only had because of the closed face, is gone.
#[test]
fn remaining_owner_is_still_served_after_another_owner_closes() {
    try_init_tracing_subscriber();
    let router = Harness::new_router();
    let owner = peer(&router);
    owner.interest_wildcard(
        1,
        InterestMode::Future,
        InterestOptions::SUBSCRIBERS + InterestOptions::QUERYABLES,
    );
    owner.declare_subscriber(None, 1, KEY);
    owner.declare_queryable(None, 1, KEY, QueryableInfoType::DEFAULT);
    let short = client(&router);
    short.declare_subscriber(None, 1, KEY);
    short.declare_queryable(None, 1, KEY, QueryableInfoType::DEFAULT);
    assert_eq!(owner.recorder().subscribers().len(), 1);
    assert_eq!(owner.recorder().queryables().len(), 1);

    let closed = close(short);

    assert_eq!(
        owner.recorder().undeclared_subscribers().len(),
        1,
        "the last owner must be told that the closed face's subscription is gone"
    );
    assert_eq!(
        owner.recorder().undeclared_queryables().len(),
        1,
        "the last owner must be told that the closed face's queryable is gone"
    );
    let publisher = client(&router);
    publisher.put(KEY.to_string(), vec![1]);
    publisher.query(1, KEY.to_string());
    assert_eq!(owner.recorder().pushes().len(), 1);
    assert_eq!(owner.recorder().requests().len(), 1);
    assert_released(&router, KEY, &closed);
}
