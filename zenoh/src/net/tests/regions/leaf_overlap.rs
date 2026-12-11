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

//! Gateways with `leaf_routers` on and off side by side, and a leaf router that overlaps two of
//! them, as during an enablement one gateway at a time while leaf routers move between gateways.
//!
//! ```text
//!     N ––– G1 ––– G2 ––– N      north region (G1–N, G2–N, G1–G2)
//!           |      |
//!           +– Z –-+             Z: a leaf router
//! ```
//!
//! N has a session with a subscriber `up` and a queryable `nq`; Z has a session with a subscriber
//! `down` and a queryable `zq`. [`measure`] sends one Put each way and one query each way, and
//! answers every request with one reply and one final.
//!
//! - **Moved:** Z was on G1. Its link to G1 died: Z dropped its face, while G1 keeps its face for Z
//!   until Z's lease expires there; Z is on G2 meanwhile. This is the ordinary overlap of a leaf
//!   router that moves. Whatever the modes of G1 and G2, everything is delivered once; a query
//!   from N gets its reply at once and its final when G1 drops its face, as without the option.
//! - **Redial window:** the same move, at the moment Z's new link to G2 is up and Z has not yet
//!   removed G1 from its own state. With the option on G2, everything is delivered once.
//! - **Both live:** Z uses live sessions with both gateways at once (multi-homed), which breaks
//!   the deployment contract of the option. Without the option a Put reaches N once; with it on
//!   both gateways, twice; with it on one of them, once or twice, depending on the election of the
//!   gateway without it. Each query is still closed with exactly one final.

use std::collections::BTreeSet;

use zenoh_protocol::{
    core::{Bound, Region, WhatAmI},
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
const LEAF_OFF: &str = r#"{ south: [{ filters: [{ modes: ["router"] }] }] }"#;

/// All pairs of modes (G1, G2).
const MODES: [(bool, bool); 4] = [(false, false), (true, false), (false, true), (true, true)];

/// Runs for the cases whose outcome depends on the randomly drawn Zenoh IDs.
const RUNS: usize = 20;

fn gateway(leaf: bool) -> Harness {
    HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([SOUTH, Region::Local])
        .gateway(if leaf { LEAF_ON } else { LEAF_OFF })
        .build()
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

/// What [`measure`] observed. A query is (requests received by the answering session, replies
/// received by the querier, finals received by the querier).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Counts {
    put_up: usize,
    put_down: usize,
    query_down: (usize, usize, usize),
    query_up: (usize, usize, usize),
}

fn replies(f: &MockFace, qid: u32) -> usize {
    f.recorder()
        .responses()
        .iter()
        .filter(|r| r.rid == qid)
        .count()
}

fn finals(f: &MockFace, qid: u32) -> usize {
    f.recorder()
        .response_finals()
        .iter()
        .filter(|r| r.rid == qid)
        .count()
}

/// `querier` queries `key` with the id `qid`; every request `answerer` receives is answered with
/// one reply and one final.
fn ask(
    querier: &MockFace,
    answerer: &MockFace,
    qid: u32,
    key: &str,
    settle: &mut dyn FnMut(),
) -> (usize, usize, usize) {
    let before = answerer.recorder().requests().len();
    querier.query(qid, key.to_string());
    settle();
    let new = answerer.recorder().requests()[before..].to_vec();
    for r in &new {
        answerer.reply(r.id, key.to_string());
        answerer.reply_final(r.id);
    }
    settle();
    (new.len(), replies(querier, qid), finals(querier, qid))
}

fn declare(ns: &MockFace, zs: &MockFace) {
    ns.declare_subscriber(None, 1, "up");
    ns.declare_queryable(None, 2, "nq", QueryableInfoType::DEFAULT);
    zs.declare_subscriber(None, 3, "down");
    zs.declare_queryable(None, 4, "zq", QueryableInfoType::DEFAULT);
}

/// One Put and one query in each direction; `qid` and `qid + 1` are fresh request ids.
fn measure(ns: &MockFace, zs: &MockFace, qid: u32, settle: &mut dyn FnMut()) -> Counts {
    let up = ns.recorder().pushes().len();
    let down = zs.recorder().pushes().len();
    zs.put("up", vec![1]);
    settle();
    ns.put("down", vec![2]);
    settle();
    Counts {
        put_up: ns.recorder().pushes().len() - up,
        put_down: zs.recorder().pushes().len() - down,
        query_down: ask(ns, zs, qid, "zq", settle),
        query_up: ask(zs, ns, qid + 1, "nq", settle),
    }
}

/// Everything delivered once, and each query closed.
const ONCE: Counts = Counts {
    put_up: 1,
    put_down: 1,
    query_down: (1, 1, 1),
    query_up: (1, 1, 1),
};

fn both_live(on1: bool, on2: bool) -> Counts {
    let (g1, g2, n, z) = (gateway(on1), gateway(on2), router(), router());
    let (ns, zs) = (n.new_session(), z.new_session());
    let mut g1_z = connect_south(&g1, &z);
    let mut g2_z = connect_south(&g2, &z);
    let mut g1_n = connect_north(&g1, &n);
    let mut g2_n = connect_north(&g2, &n);
    let mut g1_g2 = connect_north(&g1, &g2);
    let mut settle = || {
        EstablishedConnection::bi_fwd_many_unbounded([
            &mut g1_z, &mut g2_z, &mut g1_n, &mut g2_n, &mut g1_g2,
        ])
    };
    settle();
    declare(&ns, &zs);
    settle();
    measure(&ns, &zs, 10, &mut settle)
}

/// Z on G1, then its link to G1 dies on its side and Z joins G2; G1 still holds its face for Z.
/// With `redial_first`, Z's link to G2 is up before Z drops its face for G1, and the first
/// measurement is taken in between. Returns (the measurement while G1 holds its face, the finals
/// the north querier got for that query once G1 dropped the face, a measurement after that).
fn moved(on_old: bool, on_new: bool, redial_first: bool) -> (Counts, usize, Counts) {
    let (g1, g2, n, z) = (gateway(on_old), gateway(on_new), router(), router());
    let (ns, zs) = (n.new_session(), z.new_session());
    let mut g1_n = connect_north(&g1, &n);
    let mut g2_n = connect_north(&g2, &n);
    let mut g1_g2 = connect_north(&g1, &g2);
    let mut g1_z = connect_south(&g1, &z);
    EstablishedConnection::bi_fwd_many_unbounded([&mut g1_n, &mut g2_n, &mut g1_g2, &mut g1_z]);
    declare(&ns, &zs);
    EstablishedConnection::bi_fwd_many_unbounded([&mut g1_n, &mut g2_n, &mut g1_g2, &mut g1_z]);

    // From here on nothing crosses the link between G1 and Z: it is dead.
    if !redial_first {
        g1_z.b2a.demux.as_ref().unwrap().closed();
    }
    let mut g2_z = connect_south(&g2, &z);
    let mut settle = || {
        EstablishedConnection::bi_fwd_many_unbounded([&mut g1_n, &mut g2_n, &mut g1_g2, &mut g2_z])
    };
    settle();
    let during = measure(&ns, &zs, 20, &mut settle);
    if redial_first {
        g1_z.b2a.demux.as_ref().unwrap().closed();
        settle();
    }

    // Z's lease expires at G1.
    g1_z.a2b.demux.as_ref().unwrap().closed();
    settle();
    let closed = finals(&ns, 20);
    (during, closed, measure(&ns, &zs, 30, &mut settle))
}

#[test]
fn test_moved_leaf_is_served_once_whatever_the_modes() {
    try_init_tracing_subscriber();
    for (on_old, on_new) in MODES {
        let (during, closed, after) = moved(on_old, on_new, false);
        let case = format!("old gateway {on_old}, new gateway {on_new}");
        assert_eq!(
            during,
            Counts {
                query_down: (1, 1, 0),
                ..ONCE
            },
            "{case}: once each, the north query waiting for the old gateway's final"
        );
        assert_eq!(closed, 1, "{case}: the old gateway closes the query once");
        assert_eq!(after, ONCE, "{case}");
    }
}

#[test]
fn test_redial_window_is_served_once_by_a_new_gateway_with_the_option() {
    try_init_tracing_subscriber();
    for on_old in [false, true] {
        for _ in 0..RUNS {
            let (during, closed, after) = moved(on_old, true, true);
            assert_eq!(
                (during.put_up, during.put_down),
                (1, 1),
                "old gateway {on_old}: one copy each way while Z still lists the old gateway"
            );
            assert_eq!((during.query_down.0, during.query_down.1), (1, 1));
            assert_eq!((during.query_up.0, during.query_up.1), (1, 1));
            assert_eq!(closed, 1);
            assert_eq!(after, ONCE, "old gateway {on_old}");
        }
    }
}

#[test]
fn test_leaf_live_on_two_gateways() {
    try_init_tracing_subscriber();
    assert_eq!(both_live(false, false), ONCE, "without the option: once");
    let twice = Counts {
        put_up: 2,
        put_down: 2,
        query_down: (2, 2, 1),
        query_up: (2, 2, 1),
    };
    assert_eq!(
        both_live(true, true),
        twice,
        "with the option on both gateways: twice, each query closed once"
    );
    let mut seen = BTreeSet::new();
    for _ in 0..RUNS {
        for (on1, on2) in [(true, false), (false, true)] {
            seen.insert(both_live(on1, on2));
        }
    }
    assert!(
        seen.iter().all(|c| *c == ONCE || *c == twice),
        "with the option on one gateway: once or twice, each query closed once: {seen:?}"
    );
}
