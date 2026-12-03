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

const SOUTH: Region = Region::default_south(WhatAmI::Router);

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
