//! A withdrawal (undeclare of a subscriber, queryable or token) that names, by literal key, a
//! prefix K of an installed key `K/child`: K exists in the resource tree only as an intermediate
//! node without context. The receiving gateway must neither panic nor disturb `K/child`.
//! One fresh harness per case; every case is run and the results are reported together.

use std::panic::{catch_unwind, AssertUnwindSafe};

use zenoh_protocol::{
    core::{Region, WhatAmI},
    network::{
        declare::{
            common::ext::WireExprType,
            queryable::{ext::QueryableInfoType, UndeclareQueryable},
            subscriber::UndeclareSubscriber,
            token::UndeclareToken,
        },
        ext::{self, NodeIdType},
        interest::{InterestMode, InterestOptions},
        Declare, DeclareBody,
    },
};

use super::{try_init_tracing_subscriber, Connection, FaceDef, Harness, HarnessBuilder, MockFace};
use crate::net::{primitives::Primitives, routing::dispatcher::resource::Resource};

#[derive(Clone, Copy, Debug)]
enum Kind {
    Subscriber,
    Queryable,
    Token,
}

#[derive(Clone, Copy, Debug)]
enum Source {
    /// a router harness, withdrawal from a linked router (mapped router source)
    RouterFromRouter,
    /// a router harness, withdrawal from a client face (broker path)
    RouterFromClient,
    /// a router harness, withdrawal from a peer face
    RouterFromPeer,
    /// a peer harness, withdrawal from a peer face
    PeerFromPeer,
    /// a peer harness, withdrawal from a client face
    PeerFromClient,
}

fn declare(face: &MockFace, kind: Kind, key: &str) {
    match kind {
        Kind::Subscriber => face.declare_subscriber(None, 1, key.to_string()),
        Kind::Queryable => {
            face.declare_queryable(None, 1, key.to_string(), QueryableInfoType::DEFAULT)
        }
        Kind::Token => face.declare_token(None, 1, key.to_string()),
    }
}

fn withdraw_by_key(face: &MockFace, kind: Kind, key: &str) {
    let ext_wire_expr = WireExprType {
        wire_expr: key.to_string().into(),
    };
    let body = match kind {
        Kind::Subscriber => DeclareBody::UndeclareSubscriber(UndeclareSubscriber {
            id: 0,
            ext_wire_expr,
        }),
        Kind::Queryable => DeclareBody::UndeclareQueryable(UndeclareQueryable {
            id: 0,
            ext_wire_expr,
        }),
        Kind::Token => DeclareBody::UndeclareToken(UndeclareToken {
            id: 0,
            ext_wire_expr,
        }),
    };
    face.face.send_declare(&mut Declare {
        interest_id: None,
        ext_qos: ext::QoSType::DECLARE,
        ext_tstamp: None,
        ext_nodeid: NodeIdType::DEFAULT,
        body,
    });
}

fn child_alive(h: &Harness) -> bool {
    let tables = h.gateway.tables.tables.read();
    let Ok(tables) = tables else { return false };
    Resource::get_resource(tables.data._get_root(), "k/child").is_some_and(|r| r.ctx.is_some())
}

/// Returns None if the case ran without panic and `k/child` is still installed, else a reason.
fn case(source: Source, kind: Kind) -> Option<String> {
    let (h, _keep, face) = match source {
        Source::RouterFromRouter => {
            let r0 = HarnessBuilder::new()
                .mode(WhatAmI::Router)
                .subregions([Region::Local])
                .build();
            let r1 = HarnessBuilder::new()
                .mode(WhatAmI::Router)
                .subregions([Region::Local])
                .build();
            let mut c = Connection {
                a: &r0,
                b: &r1,
                a2b: FaceDef::default().mode(WhatAmI::Router),
                b2a: FaceDef::default().mode(WhatAmI::Router),
            }
            .establish();
            c.bi_fwd();
            let face = c.b2a;
            let _ = c.a2b;
            (r1, Some(r0), face)
        }
        Source::RouterFromClient | Source::RouterFromPeer => {
            let h = Harness::new_router();
            let mode = if matches!(source, Source::RouterFromClient) {
                WhatAmI::Client
            } else {
                WhatAmI::Peer
            };
            let face = h.new_face(
                FaceDef::default()
                    .mode(mode)
                    .region(Region::default_south(mode)),
            );
            (h, None, face)
        }
        Source::PeerFromPeer | Source::PeerFromClient => {
            let h = Harness::new_peer();
            let mode = if matches!(source, Source::PeerFromClient) {
                WhatAmI::Client
            } else {
                WhatAmI::Peer
            };
            let face = h.new_face(
                FaceDef::default()
                    .mode(mode)
                    .region(Region::default_south(mode)),
            );
            (h, None, face)
        }
    };
    declare(&face, kind, "k/child");
    if !child_alive(&h) {
        return Some("k/child was not installed (setup)".into());
    }
    let r = catch_unwind(AssertUnwindSafe(|| withdraw_by_key(&face, kind, "k")));
    if let Err(e) = r {
        let msg = e
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| e.downcast_ref::<&str>().map(|s| s.to_string()))
            .unwrap_or_default();
        return Some(format!("PANIC: {msg}"));
    }
    (!child_alive(&h)).then(|| "k/child lost".into())
}

#[test]
fn test_withdrawal_of_a_contextless_prefix_is_harmless() {
    try_init_tracing_subscriber();
    let mut bad = Vec::new();
    for source in [
        Source::RouterFromRouter,
        Source::RouterFromClient,
        Source::RouterFromPeer,
        Source::PeerFromPeer,
        Source::PeerFromClient,
    ] {
        for kind in [Kind::Subscriber, Kind::Queryable, Kind::Token] {
            let r = case(source, kind);
            println!(
                "PREFIX-WITHDRAWAL {source:?} {kind:?}: {}",
                r.as_deref().unwrap_or("ok")
            );
            if let Some(r) = r {
                bad.push(format!("{source:?} {kind:?}: {r}"));
            }
        }
    }
    assert!(bad.is_empty(), "{bad:#?}");
}

/// A keyed token withdrawal of a contextless prefix `k` from a mapped router source (a "forget"
/// for which no positive ever arrived) is handled as one for a key that does not exist at all
/// (`q`): same forwarding to an interested client, and `k/child` survives. A later real token on
/// `k` is still declared and withdrawn as usual.
#[test]
fn test_token_on_a_contextless_prefix_keeps_its_semantics() {
    try_init_tracing_subscriber();
    let r0 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local, Region::default_south(WhatAmI::Client)])
        .build();
    let r1 = HarnessBuilder::new()
        .mode(WhatAmI::Router)
        .subregions([Region::Local, Region::default_south(WhatAmI::Client)])
        .build();
    let mut c = Connection {
        a: &r0,
        b: &r1,
        a2b: FaceDef::default().mode(WhatAmI::Router),
        b2a: FaceDef::default().mode(WhatAmI::Router),
    }
    .establish();
    c.bi_fwd();
    let observer = r1.new_face(
        FaceDef::default()
            .mode(WhatAmI::Client)
            .region(Region::default_south(WhatAmI::Client)),
    );
    observer.interest(
        1,
        InterestMode::CurrentFuture,
        InterestOptions::TOKENS,
        "**".to_string(),
    );
    let from_r0 = &c.b2a;
    from_r0.declare_token(None, 0, "k/child".to_string());
    assert!(child_alive(&r1));
    let undeclared = || observer.recorder().undeclared_tokens().len();

    let before = undeclared();
    withdraw_by_key(from_r0, Kind::Token, "q");
    let absent = undeclared() - before;
    let before = undeclared();
    withdraw_by_key(from_r0, Kind::Token, "k");
    let contextless = undeclared() - before;
    println!(
        "PREFIX-WITHDRAWAL token forwarding: absent key {absent}, contextless prefix {contextless}"
    );
    assert_eq!(contextless, absent, "forwarding differs from an absent key");
    assert!(child_alive(&r1), "k/child lost");

    let seen = observer.recorder().tokens().len();
    from_r0.declare_token(None, 0, "k".to_string());
    assert_eq!(
        observer.recorder().tokens().len(),
        seen + 1,
        "token k not declared"
    );
    let before = undeclared();
    withdraw_by_key(from_r0, Kind::Token, "k");
    assert_eq!(undeclared(), before + 1, "token k not withdrawn");
    assert!(child_alive(&r1), "k/child lost");
}
