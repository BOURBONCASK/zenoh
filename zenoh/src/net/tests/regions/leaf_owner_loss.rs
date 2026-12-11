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

//! The tests of `owner_loss.rs`, with every gateway in leaf mode (`leaf_routers: true` on its
//! south subregion, including the gateway built without the fix of the list of queryables).
//!
//! They show that the option leaves the owner-loss behaviour unchanged: the gateway still takes
//! back its copies of subscribers and tokens when a region loses its last owner with a router,
//! keeps them while an independent owner of the same key remains, does not take queryables back
//! yet, and replays its copies to routers that join later. The leaf admission hands the routers
//! it removes to that cleanup as before.
//!
//! What becomes of the copies of a gateway when an owner goes away.
//!
//! A gateway gives each region its own copy of an entity (queryable, subscriber, token) that
//! another region owns. It takes the copy back when the region it gave it to is the only owner
//! left, and keeps it for as long as another region owns the entity.
//!
//! ```text
//!     G1 ––– G2        gateways, linked in their north region
//!     |       |
//!     R       R'       routers of the south subregion of each gateway
//! ```
//!
//! In most of these tests the other owner goes away with the router that declared it (a
//! session that expires, a neighbour that is lost, a router that leaves the mesh) rather than
//! by an undeclaration, at a gateway that also holds its own copy in the region of that router.
//!
//! The arrays are `[queryable, subscriber, token]`. Queryables are not taken back yet, see
//! [`NOT_TAKEN_BACK`].

use zenoh_config::ZenohId;
use zenoh_protocol::{
    core::{Bound, Region, WhatAmI, ZenohIdProto},
    network::declare::queryable::ext::QueryableInfoType,
};
use zenoh_transport::TransportPeerEventHandler;

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, MockFace,
};

const SOUTH: Region = Region::South {
    id: 0,
    mode: WhatAmI::Router,
};
const LEAF_ON: &str = r#"{ south: [{ filters: [{ modes: ["router"] }], leaf_routers: true }] }"#;

/// What stays, for now, of the copies that a gateway must take back when a region loses its
/// last owner with a router: the queryable.
///
/// A router without the fix of the list of queryables (see
/// [`test_gateway_copy_is_replayed_after_the_other_owner_undeclared`]) no longer announces its
/// own queryable to the gateways it joins once the copy it was given is taken back from it by an
/// undeclaration (see [`test_router_joins_a_gateway_after_its_copies_were_taken_back`]). So
/// queryables are left as they were until the routers of the regions concerned have that fix,
/// see [`test_queryable_copies_are_not_taken_back_yet`].
const NOT_TAKEN_BACK: [bool; 3] = [true, false, false];

fn gateway() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(LEAF_ON)
        .build()
}

fn router() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build()
}

/// The router `r` after a restart: a new router with the same Zenoh ID.
fn restarted(r: &Harness) -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .zid(ZenohId::from(r.zid()))
        .build()
}

/// Connects `south` to the south subregion of `gateway`.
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

/// Links two routers in their north region.
fn connect_north<'a>(a: &'a Harness, b: &'a Harness) -> EstablishedConnection {
    Connection {
        a,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b,
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish()
}

/// Forwards messages until the network is quiet.
fn settle<const N: usize>(conns: [&mut EstablishedConnection; N]) {
    EstablishedConnection::bi_fwd_many_unbounded(conns);
}

/// The gateway of `conn` (its side A) drops its session with the router: the lease expired.
/// The router is not told.
fn expire(conn: &EstablishedConnection) {
    conn.a2b
        .demux
        .as_ref()
        .expect("the face of the gateway should have a DeMux")
        .closed();
}

fn declare_kst(session: &MockFace) {
    session.declare_queryable(None, 1, "k", QueryableInfoType::DEFAULT);
    session.declare_subscriber(None, 2, "s");
    session.declare_token(None, 3, "t");
}

fn undeclare_kst(session: &MockFace) {
    session.undeclare_queryable(1);
    session.undeclare_subscriber(2);
    session.undeclare_token(3);
}

/// Whether `h` holds the queryable `k`, the subscriber `s` and the token `t` with one of
/// `routers` as a source.
fn kst_from(h: &Harness, routers: &[ZenohIdProto]) -> [bool; 3] {
    let tables = h.gateway.tables.tables.read().unwrap();
    let routers = routers
        .iter()
        .map(|zid| zid.to_string())
        .collect::<Vec<_>>();
    // The fields of `Sources` are private: read them as the adminspace does.
    let from = |sources: &crate::net::routing::hat::Sources| {
        serde_json::to_value(sources).unwrap()["routers"]
            .as_array()
            .unwrap()
            .iter()
            .any(|zid| routers.iter().any(|r| zid.as_str() == Some(r.as_str())))
    };
    [
        tables
            .sourced_queryables()
            .iter()
            .any(|(r, s)| r.expr() == "k" && from(s)),
        tables
            .sourced_subscribers()
            .iter()
            .any(|(r, s)| r.expr() == "s" && from(s)),
        tables
            .sourced_tokens()
            .iter()
            .any(|(r, s)| r.expr() == "t" && from(s)),
    ]
}

/// Whether `h` holds `k`, `s` and `t` at all.
fn knows_kst(h: &Harness) -> [bool; 3] {
    let tables = h.gateway.tables.tables.read().unwrap();
    [
        tables.sourced_queryables().keys().any(|r| r.expr() == "k"),
        tables.sourced_subscribers().keys().any(|r| r.expr() == "s"),
        tables.sourced_tokens().keys().any(|r| r.expr() == "t"),
    ]
}

/// R (south of G) and the north router N own the same entities, so G holds, in each region, its
/// own copy of the other region's. N undeclares them. G's copies of R's entities in the north
/// region stay, and a router that joins the north region afterwards must be sent them.
#[test]
fn test_gateway_copy_is_replayed_after_the_other_owner_undeclared() {
    try_init_tracing_subscriber();

    let g = gateway();
    let n = router();
    let r = router();
    let mut g_n = connect_north(&g, &n);
    let mut g_r = connect_south(&g, &r);
    let session = r.new_session();
    let north_session = n.new_session();
    declare_kst(&session);
    declare_kst(&north_session);
    settle([&mut g_n, &mut g_r]);
    assert_eq!(kst_from(&r, &[g.zid()]), [true; 3]);
    assert_eq!(kst_from(&n, &[g.zid()]), [true; 3]);

    undeclare_kst(&north_session);
    settle([&mut g_n, &mut g_r]);
    assert_eq!(
        kst_from(&r, &[g.zid()]),
        [false; 3],
        "R must not keep the gateway's copy of entities that are gone"
    );
    assert_eq!(
        kst_from(&n, &[g.zid()]),
        [true; 3],
        "N should still hold the gateway's copy of R's entities"
    );

    let n2 = router();
    let mut g_n2 = connect_north(&g, &n2);
    settle([&mut g_n, &mut g_r, &mut g_n2]);
    assert_eq!(
        kst_from(&n2, &[g.zid()]),
        [true; 3],
        "a router that joins later must be sent the gateway's copy of R's entities"
    );
}

/// The router R restarts without closing its session with G1 and comes back on G2 while G1
/// still holds that session. For as long as G1 does, G2 rightly gives R the entities G1
/// announces. When G1 drops the old session, both gateways must take back what they gave on
/// its behalf: R must not keep its own entities as entities of G2, and the gateways must not
/// keep them once R is gone.
#[test]
fn test_router_back_on_another_gateway_before_its_old_session_expires() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let gateways = [g1.zid(), g2.zid()];
    let mut g1_g2 = connect_north(&g1, &g2);

    let r = router();
    let mut g1_r = connect_south(&g1, &r);
    let session = r.new_session();
    declare_kst(&session);
    settle([&mut g1_g2, &mut g1_r]);
    assert_eq!(knows_kst(&g2), [true; 3], "G2 should know R's entities");
    assert_eq!(
        kst_from(&r, &gateways),
        [false; 3],
        "a region must not get the entities only it owns"
    );

    // R restarts and lands on G2; G1 still has its face for the old R.
    let r2 = restarted(&r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session2 = r2.new_session();
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g2_r2]);
    assert_eq!(
        kst_from(&r2, &gateways),
        [true; 3],
        "while G1 holds the old session, G2 gives R the entities G1 announces"
    );

    expire(&g1_r);
    settle([&mut g1_g2, &mut g2_r2]);
    assert_eq!(
        kst_from(&g2, &[g1.zid()]),
        NOT_TAKEN_BACK,
        "G1 must take back what it announced for a router it no longer has"
    );
    assert_eq!(
        kst_from(&r2, &gateways),
        NOT_TAKEN_BACK,
        "R must not keep its own entities as entities of the gateway"
    );
    assert_eq!(knows_kst(&g1), [true; 3], "G1 should know R's entities");

    // What R declared is still reached from the other gateway, once.
    let client = g1.new_session();
    client.put("s", vec![0]);
    client.query(1, "k");
    settle([&mut g1_g2, &mut g2_r2]);
    assert_eq!(session2.recorder().pushes().len(), 1);
    assert_eq!(session2.recorder().requests().len(), 1);

    // R leaves for good: nothing may stay behind on the gateways.
    g2_r2.disconnect();
    settle([&mut g1_g2]);
    assert_eq!(
        knows_kst(&g1),
        NOT_TAKEN_BACK,
        "G1 keeps entities with no owner"
    );
    assert_eq!(
        knows_kst(&g2),
        NOT_TAKEN_BACK,
        "G2 keeps entities with no owner"
    );

    // ... so that R, when it comes back, is not given its own entities.
    let r3 = restarted(&r);
    let mut g1_r3 = connect_south(&g1, &r3);
    let session3 = r3.new_session();
    declare_kst(&session3);
    settle([&mut g1_g2, &mut g1_r3]);
    assert_eq!(
        kst_from(&r3, &gateways),
        NOT_TAKEN_BACK,
        "a region must not get the entities only it owns"
    );
    assert_eq!(knows_kst(&g2), [true; 3], "G2 should know R's entities");
}

/// The case of [`test_router_back_on_another_gateway_before_its_old_session_expires`], for
/// what is not taken back yet (see [`NOT_TAKEN_BACK`]): when G1 drops the old session, G2 takes
/// its copies of the subscriber and of the token back from R, and sends R no undeclaration of a
/// queryable. The queryable of R is reached from each gateway, as before.
#[test]
fn test_queryable_copies_are_not_taken_back_yet() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let mut g1_g2 = connect_north(&g1, &g2);

    let r = router();
    let mut g1_r = connect_south(&g1, &r);
    let session = r.new_session();
    declare_kst(&session);
    settle([&mut g1_g2, &mut g1_r]);

    let r2 = restarted(&r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session2 = r2.new_session();
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g2_r2]);

    expire(&g1_r);
    settle([&mut g1_g2, &mut g2_r2]);
    // What G2 sent R.
    let sent = g2_r2.a2b.recorder();
    assert_eq!(sent.undeclared_subscribers().len(), 1);
    assert_eq!(sent.undeclared_tokens().len(), 1);
    assert_eq!(
        sent.undeclared_queryables().len(),
        0,
        "a router must not be sent the undeclaration of a queryable yet"
    );

    for (n, gateway) in [&g1, &g2].into_iter().enumerate() {
        gateway.new_session().query(n as u32, "k");
        settle([&mut g1_g2, &mut g2_r2]);
        assert_eq!(session2.recorder().requests().len(), n + 1);
    }
}

/// Control: R leaves G1 (its session is closed) before it joins G2. R never gets its own
/// entities.
#[test]
fn test_router_on_another_gateway_after_its_old_session_ended() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let gateways = [g1.zid(), g2.zid()];
    let mut g1_g2 = connect_north(&g1, &g2);

    let r = router();
    let mut g1_r = connect_south(&g1, &r);
    let session = r.new_session();
    declare_kst(&session);
    settle([&mut g1_g2, &mut g1_r]);

    g1_r.disconnect();
    settle([&mut g1_g2]);
    assert_eq!(knows_kst(&g2), [false; 3]);

    let r2 = restarted(&r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session2 = r2.new_session();
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g2_r2]);
    assert_eq!(kst_from(&r2, &gateways), [false; 3]);
    assert_eq!(knows_kst(&g1), [true; 3]);
}

/// R on G1 and R' on G2 own the same entities, so each gets the gateway's copy of the other's.
/// Then R leaves. G1 must take back what it announced for R, and G2 its copy from R', which is
/// the only owner left. The copy G1 holds in its south subregion is that of the entities of R':
/// it stays, and a router that joins this subregion later is sent it.
#[test]
fn test_router_leaves_a_gateway_that_holds_a_copy_for_its_region() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let gateways = [g1.zid(), g2.zid()];
    let mut g1_g2 = connect_north(&g1, &g2);

    let r = router();
    let r2 = router();
    let mut g1_r = connect_south(&g1, &r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session = r.new_session();
    let session2 = r2.new_session();
    declare_kst(&session);
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g1_r, &mut g2_r2]);
    assert_eq!(kst_from(&r, &gateways), [true; 3]);
    assert_eq!(kst_from(&r2, &gateways), [true; 3]);

    g1_r.disconnect();
    settle([&mut g1_g2, &mut g2_r2]);
    assert_eq!(
        kst_from(&g2, &[g1.zid()]),
        NOT_TAKEN_BACK,
        "G1 must take back what it announced for a router it no longer has"
    );
    assert_eq!(
        kst_from(&r2, &gateways),
        NOT_TAKEN_BACK,
        "G2 must take back its copy of the entities of a router that left"
    );

    let r3 = router();
    let mut g1_r3 = connect_south(&g1, &r3);
    settle([&mut g1_g2, &mut g2_r2, &mut g1_r3]);
    assert_eq!(
        kst_from(&r3, &[g1.zid()]),
        [true; 3],
        "a router that joins later must be sent the gateway's copy of the entities of R'"
    );
}

/// R on G1 and R' on G2 own the same entities, so each gets the gateway's copy of the other's.
/// Then the link between the gateways is lost: each gateway must take its copy back from its
/// south subregion, which is the only owner left.
#[test]
fn test_gateway_loses_the_neighbour_that_owned_the_other_entity() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let gateways = [g1.zid(), g2.zid()];
    let mut g1_g2 = connect_north(&g1, &g2);

    let r = router();
    let r2 = router();
    let mut g1_r = connect_south(&g1, &r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session = r.new_session();
    let session2 = r2.new_session();
    declare_kst(&session);
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g1_r, &mut g2_r2]);
    assert_eq!(kst_from(&r, &gateways), [true; 3]);
    assert_eq!(kst_from(&r2, &gateways), [true; 3]);

    g1_g2.disconnect();
    settle([&mut g1_r, &mut g2_r2]);
    assert_eq!(
        kst_from(&r, &gateways),
        NOT_TAKEN_BACK,
        "G1 must take back its copy of the entities of a neighbour it lost"
    );
    assert_eq!(
        kst_from(&r2, &gateways),
        NOT_TAKEN_BACK,
        "G2 must take back its copy of the entities of a neighbour it lost"
    );
}

/// ```text
///     G ––– M ––– N     routers of the north region
///     |
///     R
/// ```
///
/// R and a session of N own the same entities, so R gets G's copy of N's. Then N leaves. G is
/// not its neighbour: it learns it from the link state of M, and must take its copy back from
/// R all the same.
#[test]
fn test_gateway_learns_by_link_state_that_the_other_owner_left() {
    try_init_tracing_subscriber();

    let g = gateway();
    let m = router();
    let n = router();
    let r = router();
    let mut g_m = connect_north(&g, &m);
    let mut m_n = connect_north(&m, &n);
    let mut g_r = connect_south(&g, &r);
    let session = r.new_session();
    let north_session = n.new_session();
    declare_kst(&session);
    declare_kst(&north_session);
    settle([&mut g_m, &mut m_n, &mut g_r]);
    assert_eq!(kst_from(&r, &[g.zid()]), [true; 3]);
    assert_eq!(kst_from(&g, &[n.zid()]), [true; 3]);

    m_n.disconnect();
    settle([&mut g_m, &mut g_r]);
    assert_eq!(
        kst_from(&g, &[n.zid()]),
        [false; 3],
        "G should have learnt that N left"
    );
    assert_eq!(
        kst_from(&r, &[g.zid()]),
        NOT_TAKEN_BACK,
        "G must take back its copy of the entities of a router that left the mesh"
    );
    assert_eq!(
        kst_from(&m, &[g.zid()]),
        [true; 3],
        "M should still hold G's copy of R's entities"
    );
}

/// ```text
///     G1 ––– G2 ––– G3
/// ```
///
/// The router R comes back on G2 while G1 still holds its old session, as in
/// [`test_router_back_on_another_gateway_before_its_old_session_expires`]: G2 gives R a copy of
/// its own entities and takes it back, by an undeclaration, when G1 drops the old session. R
/// then moves to G3. R must announce its entities to G3 as to any gateway it joins: what the
/// gateway took back was its copy, not the entities of R.
#[test]
fn test_router_joins_a_gateway_after_its_copies_were_taken_back() {
    try_init_tracing_subscriber();

    let g1 = gateway();
    let g2 = gateway();
    let g3 = gateway();
    let gateways = [g1.zid(), g2.zid(), g3.zid()];
    let mut g1_g2 = connect_north(&g1, &g2);
    let mut g2_g3 = connect_north(&g2, &g3);

    let r = router();
    let mut g1_r = connect_south(&g1, &r);
    let session = r.new_session();
    declare_kst(&session);
    settle([&mut g1_g2, &mut g2_g3, &mut g1_r]);

    let r2 = restarted(&r);
    let mut g2_r2 = connect_south(&g2, &r2);
    let session2 = r2.new_session();
    declare_kst(&session2);
    settle([&mut g1_g2, &mut g2_g3, &mut g2_r2]);
    assert_eq!(kst_from(&r2, &gateways), [true; 3]);

    expire(&g1_r);
    settle([&mut g1_g2, &mut g2_g3, &mut g2_r2]);
    assert_eq!(
        kst_from(&r2, &gateways),
        NOT_TAKEN_BACK,
        "R must not keep its own entities as entities of the gateway"
    );

    g2_r2.disconnect();
    settle([&mut g1_g2, &mut g2_g3]);
    assert_eq!(
        knows_kst(&g3),
        NOT_TAKEN_BACK,
        "G3 keeps entities with no owner"
    );

    let mut g3_r2 = connect_south(&g3, &r2);
    settle([&mut g1_g2, &mut g2_g3, &mut g3_r2]);
    assert_eq!(
        knows_kst(&g3),
        [true; 3],
        "R must announce its entities to the gateway it joins"
    );
    assert_eq!(knows_kst(&g1), [true; 3], "G1 should know R's entities");
    assert_eq!(
        kst_from(&r2, &gateways),
        NOT_TAKEN_BACK,
        "a region must not get the entities only it owns"
    );

    let client = g1.new_session();
    client.put("s", vec![0]);
    client.query(1, "k");
    settle([&mut g1_g2, &mut g2_g3, &mut g3_r2]);
    assert_eq!(session2.recorder().pushes().len(), 1);
    assert_eq!(session2.recorder().requests().len(), 1);
}

// Routers of an earlier build next to routers of this one.
//
// A router without the fix of the list of queryables (see
// `test_gateway_copy_is_replayed_after_the_other_owner_undeclared`) drops a resource from its
// list when it is sent the undeclaration of the last queryable of another router on it,
// although its own queryable is still on the resource: the routers that join it later are not
// sent that queryable. That is harmless for as long as no router is sent the undeclaration of
// a copy on a resource it owns, and the tests below show what happens when one is, and that
// a gateway that does not take queryables back yet (see `NOT_TAKEN_BACK`) sends none when a
// region loses its last owner with a router. The routers built by `old_gateway` and
// `old_router` differ from the others in that list only.

/// A gateway without the fix of the list of queryables.
fn old_gateway() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(LEAF_ON)
        .without_queryable_list_fix(true)
        .build()
}

/// A router without the fix of the list of queryables.
fn old_router() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .without_queryable_list_fix(true)
        .build()
}

fn declare_k(session: &MockFace) {
    session.declare_queryable(None, 1, "k", QueryableInfoType::DEFAULT);
}

/// A session of the gateway G and a session of R, in the south subregion of G, each have a
/// queryable on `k`, so R holds G's copy. The session of G undeclares, and G takes its copy
/// back from R. Then R joins a second gateway, which queries `k`.
///
/// Returns the number of queries that R's queryable got.
fn queries_after_a_copy_was_undeclared(r: &Harness) -> usize {
    let g = gateway();
    let mut g_r = connect_south(&g, r);
    let local = g.new_session();
    let session = r.new_session();
    declare_k(&local);
    declare_k(&session);
    settle([&mut g_r]);
    assert!(kst_from(r, &[g.zid()])[0], "R should hold G's copy");

    local.undeclare_queryable(1);
    settle([&mut g_r]);
    assert!(!kst_from(r, &[g.zid()])[0], "G should take its copy back");

    let g2 = gateway();
    let mut g2_r = connect_south(&g2, r);
    settle([&mut g_r, &mut g2_r]);
    g2.new_session().query(1, "k");
    settle([&mut g_r, &mut g2_r]);
    session.recorder().requests().len()
}

/// What every case below comes down to: a router that is sent the undeclaration of a copy on
/// a resource it owns. With the fix it goes on announcing its queryable to the gateways it
/// joins; without it, it does not. No gateway of this test runs a different build: this
/// happens between routers of the earlier build too.
#[test]
fn test_router_announces_its_queryable_after_a_copy_on_it_was_undeclared() {
    try_init_tracing_subscriber();

    assert_eq!(queries_after_a_copy_was_undeclared(&router()), 1);
    assert_eq!(
        queries_after_a_copy_was_undeclared(&old_router()),
        0,
        "a router without the fix is expected to lose its queryable here"
    );
}

/// A session of the gateway G and a session of R1, in its south subregion, each have a
/// queryable on `k`. R1 undeclares its own: G's copy stays, and a gateway with the fix of
/// the list still sends it to a router that joins later. R2, which has a queryable on `k` as
/// well, joins. The session of G undeclares, and G takes its copy back from R2. Then R2 joins
/// a second gateway, which queries `k`.
///
/// Returns whether R2 was sent G's copy, and the number of queries that R2's queryable got.
fn queries_after_a_replayed_copy_was_undeclared(g: &Harness, r2: &Harness) -> (bool, usize) {
    let r1 = router();
    let mut g_r1 = connect_south(g, &r1);
    let local = g.new_session();
    let session1 = r1.new_session();
    declare_k(&local);
    declare_k(&session1);
    settle([&mut g_r1]);
    session1.undeclare_queryable(1);
    settle([&mut g_r1]);

    let session2 = r2.new_session();
    declare_k(&session2);
    let mut g_r2 = connect_south(g, r2);
    settle([&mut g_r1, &mut g_r2]);
    let copy = kst_from(r2, &[g.zid()])[0];

    local.undeclare_queryable(1);
    settle([&mut g_r1, &mut g_r2]);

    let g2 = gateway();
    let mut g2_r2 = connect_south(&g2, r2);
    settle([&mut g_r1, &mut g_r2, &mut g2_r2]);
    g2.new_session().query(1, "k");
    settle([&mut g_r1, &mut g_r2, &mut g2_r2]);
    (copy, session2.recorder().requests().len())
}

/// The fix of the list makes a gateway send its copy to a router in one more case than
/// before: after the other queryable of that region was undeclared. For a router without the
/// fix that has a queryable on the same resource, this is one more copy that can be taken
/// back from it. So the first routers that get the fix do not make such a router safe, and a
/// resource with a queryable on both sides of a gateway stays exposed until both sides have
/// the fix.
#[test]
fn test_gateway_with_the_list_fix_next_to_a_router_without_it() {
    try_init_tracing_subscriber();

    assert_eq!(
        queries_after_a_replayed_copy_was_undeclared(&gateway(), &router()),
        (true, 1)
    );
    assert_eq!(
        queries_after_a_replayed_copy_was_undeclared(&old_gateway(), &old_router()),
        (false, 1),
        "without the fix the gateway does not send its copy in this case"
    );
    assert_eq!(
        queries_after_a_replayed_copy_was_undeclared(&gateway(), &old_router()),
        (true, 0),
        "a router without the fix is expected to lose its queryable here"
    );
}

/// ```text
///     N        router of the north region of X
///     |
///     X        gateway
///     |
///     R        router of the south subregion of X
/// ```
///
/// A session of N and a session of R each have a queryable on `k`, so R holds X's copy. X
/// loses N, and would take its copy back from R (not yet, see [`NOT_TAKEN_BACK`]). Then X is
/// replaced by a new gateway (it restarts), which queries `k`, as X did before.
///
/// Returns the number of undeclarations of a queryable that X sent R, and the number of
/// queries that R's queryable got, of two.
fn queries_after_the_gateway_lost_the_other_owner(r: &Harness) -> (usize, usize) {
    let x = gateway();
    let n = router();
    let mut x_n = connect_north(&x, &n);
    let mut x_r = connect_south(&x, r);
    let session = r.new_session();
    let north_session = n.new_session();
    declare_k(&session);
    declare_k(&north_session);
    settle([&mut x_n, &mut x_r]);

    x_n.disconnect();
    settle([&mut x_r]);
    let undeclared = x_r.a2b.recorder().undeclared_queryables().len();
    x.new_session().query(1, "k");
    settle([&mut x_r]);

    x_r.disconnect();
    let x2 = gateway();
    let mut x2_r = connect_south(&x2, r);
    settle([&mut x2_r]);
    x2.new_session().query(1, "k");
    settle([&mut x2_r]);
    (undeclared, session.recorder().requests().len())
}

/// A gateway that took its copy of a queryable back from a region of routers would need the
/// routers of that region to have the fix of the list: one that has not would no longer be
/// found by the gateways that join it afterwards. Queryables are not taken back yet (see
/// [`NOT_TAKEN_BACK`]): the gateway sends no undeclaration, and the router is found with and
/// without the fix.
#[test]
fn test_gateway_takes_no_copy_back_from_a_router_without_the_list_fix_yet() {
    try_init_tracing_subscriber();

    assert_eq!(
        queries_after_the_gateway_lost_the_other_owner(&router()),
        (0, 2)
    );
    assert_eq!(
        queries_after_the_gateway_lost_the_other_owner(&old_router()),
        (0, 2),
        "a router must not be sent the undeclaration of a queryable yet"
    );
}

/// ```text
///     C        gateway
///     |
///     X        gateway, in the south subregion of C
///     |
///     R        router of the south subregion of X
/// ```
///
/// A session of C and a session of R each have a queryable on `k`. R leaves X, and X would
/// take back from C the copy it gave it for R (not yet, see [`NOT_TAKEN_BACK`]). Then another
/// router joins the south subregion of C and queries `k`.
///
/// Returns the number of undeclarations of a queryable that X sent C, and the number of
/// queries that the queryable of C's session got.
fn queries_after_a_router_below_left(c: &Harness) -> (usize, usize) {
    let x = gateway();
    let r = router();
    let mut c_x = connect_south(c, &x);
    let mut x_r = connect_south(&x, &r);
    let local = c.new_session();
    let session = r.new_session();
    declare_k(&local);
    declare_k(&session);
    settle([&mut c_x, &mut x_r]);

    x_r.disconnect();
    settle([&mut c_x]);
    let undeclared = c_x.b2a.recorder().undeclared_queryables().len();

    let r2 = router();
    let mut c_r2 = connect_south(c, &r2);
    settle([&mut c_x, &mut c_r2]);
    r2.new_session().query(1, "k");
    settle([&mut c_x, &mut c_r2]);
    (undeclared, local.recorder().requests().len())
}

/// The same towards the north: a gateway that lost the routers of its south subregion would
/// take back the copy it gave the gateway above, which, with a queryable of its own on the
/// resource and without the fix of the list, would no longer send it to the routers that join
/// it. Not yet (see [`NOT_TAKEN_BACK`]): no undeclaration is sent.
#[test]
fn test_gateway_takes_no_copy_back_from_a_gateway_without_the_list_fix_yet() {
    try_init_tracing_subscriber();

    assert_eq!(queries_after_a_router_below_left(&gateway()), (0, 1));
    assert_eq!(
        queries_after_a_router_below_left(&old_gateway()),
        (0, 1),
        "a gateway must not be sent the undeclaration of a queryable yet"
    );
}

/// The gateways built in this module run their south subregion in leaf mode, the gateway
/// without the fix of the list of queryables too: every test above runs with the option on.
#[test]
fn test_the_gateways_of_this_module_are_in_leaf_mode() {
    for g in [gateway(), old_gateway()] {
        let tables = g.gateway.tables.tables.read().unwrap();
        assert!(
            tables.hats[SOUTH].is_leaf(),
            "the south subregion must be in leaf mode"
        );
        assert!(!tables.hats[Region::North].is_leaf());
    }
}
