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

//! A router of the mesh is replaced by a new process (new Zenoh ID) while a router of its south
//! subregion still holds its session with the old process, which was killed and sends nothing
//! more. That router attaches to the new process meanwhile and, being on the path from the old
//! process to the new one, sends it what it holds sourced at the old process: the old process's
//! copies of the entities of other regions, as they were at that moment.
//!
//! ```text
//!   M ===== O    old process (killed: its mesh link closes, S's session with it lingers)
//!   M ===== G    new process, with `leaf_routers` on its south subregion
//!   |       S    attached to O, then to G while its session with O lingers
//!   R            south of M; its session declares the queryables
//! ```
//!
//! With `leaf_routers`, G admits from S only what S sources: nothing sourced at O becomes an
//! entity of G, so G hands nothing of it to the mesh, and when R withdraws a queryable, no copy
//! of it stays anywhere.

use zenoh_protocol::{
    core::{Bound, Region, WhatAmI},
    network::declare::queryable::ext::QueryableInfoType,
};
use zenoh_transport::TransportPeerEventHandler;

use super::{
    try_init_tracing_subscriber, Connection, EstablishedConnection, FaceDef, Harness,
    HarnessBuilder,
};

const SOUTH: Region = Region::South {
    id: 0,
    mode: WhatAmI::Router,
};
const LEAF_ON: &str = r#"{ south: [{ filters: [{ modes: ["router"] }], leaf_routers: true }] }"#;

fn gateway(conf: Option<&str>) -> Harness {
    let builder = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local]);
    match conf {
        Some(conf) => builder.gateway(conf).build(),
        None => builder.build(),
    }
}

fn router() -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local])
        .build()
}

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

fn connect_north<'a>(a: &'a Harness, b: &'a Harness) -> EstablishedConnection {
    Connection {
        a,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b,
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish()
}

fn settle<const N: usize>(conns: [&mut EstablishedConnection; N]) {
    EstablishedConnection::bi_fwd_many_unbounded(conns);
}

/// The routers `h` lists as sources of the queryable `key` (None: not listed).
fn sources(h: &Harness, key: &str) -> Option<Vec<String>> {
    let tables = h.gateway.tables.tables.read().unwrap();
    tables
        .sourced_queryables()
        .into_iter()
        .find(|(r, _)| r.expr() == key)
        .map(|(_, s)| {
            serde_json::to_value(&s).unwrap()["routers"]
                .as_array()
                .unwrap()
                .iter()
                .map(|z| z.as_str().unwrap().to_string())
                .collect()
        })
}

fn lists(h: &Harness, key: &str, router: &Harness) -> bool {
    sources(h, key).is_some_and(|s| s.contains(&router.zid().to_string()))
}

#[test]
fn test_replaced_router_with_leaf_routers_hands_on_nothing_of_the_old_process() {
    try_init_tracing_subscriber();
    let m = gateway(None);
    let o = gateway(None);
    let (r, s) = (router(), router());
    let rs = r.new_session();
    let mut m_r = connect_south(&m, &r);
    let mut m_o = connect_north(&m, &o);
    let mut o_s = connect_south(&o, &s);
    settle([&mut m_r, &mut m_o, &mut o_s]);
    rs.declare_queryable(None, 1, "goal/1", QueryableInfoType::DEFAULT);
    settle([&mut m_r, &mut m_o, &mut o_s]);
    assert!(lists(&s, "goal/1", &o), "S holds O's copy");

    // O is killed: M sees its link close at once; S's session with O lingers.
    m_o.a2b.demux.as_ref().unwrap().closed();
    settle([&mut m_r]);
    let g = gateway(Some(LEAF_ON));
    let mut m_g = connect_north(&m, &g);
    let mut g_s = connect_south(&g, &s);
    settle([&mut m_r, &mut m_g, &mut g_s]);
    assert!(lists(&s, "goal/1", &o), "S still holds O's copy");
    assert!(
        !lists(&m, "goal/1", &g),
        "G hands nothing of O on to the mesh"
    );
    assert_eq!(
        sources(&g, "goal/1"),
        Some(vec![m.zid().to_string()]),
        "G knows the queryable from its owner's gateway only"
    );

    // S's session with O expires, then R withdraws the queryable.
    o_s.b2a.demux.as_ref().unwrap().closed();
    settle([&mut m_r, &mut m_g, &mut g_s]);
    rs.undeclare_queryable(1);
    settle([&mut m_r, &mut m_g, &mut g_s]);
    assert!(
        !lists(&m, "goal/1", &g),
        "no copy of the withdrawn queryable stays on M"
    );
    assert_eq!(sources(&g, "goal/1"), None, "G no longer lists it");
}
