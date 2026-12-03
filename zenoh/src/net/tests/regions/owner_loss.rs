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
//! The arrays are `[queryable, subscriber, token]`.

use zenoh_protocol::{
    core::{Bound, Region, WhatAmI, ZenohIdProto},
    network::declare::queryable::ext::QueryableInfoType,
};

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder, MockFace,
};

const SOUTH: Region = Region::default_south(WhatAmI::Router);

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
