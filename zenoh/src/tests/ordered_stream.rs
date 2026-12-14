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

//! A face decides once, when it is created, whether to use expression ids, assuming its
//! transport's links do not change class (`FaceState::no_key_ids`).
//!
//! Two routers on one TCP link dialed one way, as in a mesh: the face uses ids and every
//! declare-then-use key is delivered. Without multilink a transport admits one inbound link and
//! does not limit outbound ones, so a link dialed the other way still joins: admission is
//! unchanged, and the face reports it once (`FaceState::link_set_changed`) and changes nothing.
#![cfg(all(feature = "internal", feature = "transport_tcp"))]

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use zenoh_core::ztimeout;
use zenoh_protocol::core::ZenohIdProto;
use zenoh_test::get_free_tcp_port;

use crate::{config::WhatAmI, open, Config, Session};

const TIMEOUT: Duration = Duration::from_secs(60);
const KEYS: usize = 200;

fn router_config(listen: u16, connect: Option<u16>, max_links: usize) -> Config {
    let mut config = Config::default();
    config.set_mode(Some(WhatAmI::Router)).unwrap();
    config
        .listen
        .endpoints
        .set(vec![format!("tcp/127.0.0.1:{listen}").parse().unwrap()])
        .unwrap();
    config
        .connect
        .endpoints
        .set(
            connect
                .into_iter()
                .map(|p| format!("tcp/127.0.0.1:{p}").parse().unwrap())
                .collect(),
        )
        .unwrap();
    config.scouting.multicast.set_enabled(Some(false)).unwrap();
    config.scouting.gossip.set_enabled(Some(false)).unwrap();
    config.transport.unicast.set_max_links(max_links).unwrap();
    config
}

/// The face of `router` for `remote`: whether it uses no ids, whether it reported a link set
/// change, and how many ids `router` has declared to it.
fn face_of(router: &Session, remote: ZenohIdProto) -> Option<(bool, bool, usize)> {
    let gateway = router.static_runtime().unwrap().router();
    let tables = gateway.tables.tables.read().unwrap();
    tables
        .data
        .faces
        .values()
        .find(|f| f.zid == remote)
        .map(|f| {
            (
                f.no_key_ids,
                f.link_set_changed.load(Ordering::Relaxed),
                f.local_mappings.len(),
            )
        })
}

async fn eventually(what: &str, pred: impl Fn() -> bool) {
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while !pred() {
        assert!(tokio::time::Instant::now() < deadline, "timeout: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Pair {
    r: Session,
    s: Session,
    zid_r: ZenohIdProto,
    zid_s: ZenohIdProto,
    port_s: u16,
}

/// S dials R over TCP.
async fn pair(max_links: usize) -> Pair {
    let (port_r, port_s) = (get_free_tcp_port(), get_free_tcp_port());
    let r = ztimeout!(open(router_config(port_r, None, max_links))).unwrap();
    let s = ztimeout!(open(router_config(port_s, Some(port_r), max_links))).unwrap();
    let (zid_r, zid_s) = (r.zid().into(), s.zid().into());
    eventually("the faces", || {
        face_of(&r, zid_s).is_some() && face_of(&s, zid_r).is_some()
    })
    .await;
    Pair {
        r,
        s,
        zid_r,
        zid_s,
        port_s,
    }
}

impl Pair {
    /// R dials S the other way, with a link that link selection would prefer for Data.
    async fn reverse_link(&self) {
        let manager = self.r.static_runtime().unwrap().manager().clone();
        let transport = ztimeout!(manager.get_transport_unicast(&self.zid_s)).unwrap();
        let reverse = format!("tcp/127.0.0.1:{}?prio=1-7", self.port_s)
            .parse()
            .unwrap();
        ztimeout!(manager.open_transport_unicast(reverse)).unwrap();
        eventually("two links", || transport.get_links().unwrap().len() == 2).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn should_use_ids_on_one_tcp_link_and_report_a_reverse_link_without_changing_anything() {
    let p = pair(1).await;
    assert_eq!(
        face_of(&p.r, p.zid_s).map(|f| (f.0, f.1)),
        Some((false, false))
    );
    assert_eq!(
        face_of(&p.s, p.zid_r).map(|f| (f.0, f.1)),
        Some((false, false))
    );

    // R declares a subscriber on a new key to S, with a new id, and at once puts on that key
    let received = Arc::new(AtomicUsize::new(0));
    let counter = received.clone();
    let _sink = ztimeout!(p.s.declare_subscriber("ordered/**").callback(move |_| {
        counter.fetch_add(1, Ordering::Relaxed);
    }))
    .unwrap();
    let deadline = tokio::time::Instant::now() + TIMEOUT;
    while received.load(Ordering::Relaxed) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no route from R to S"
        );
        ztimeout!(p.r.put("ordered/warm-up", "w")).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let warm_up = received.load(Ordering::Relaxed);
    let (_, _, ids_before) = face_of(&p.r, p.zid_s).unwrap();
    let mut subscribers = Vec::with_capacity(KEYS);
    for i in 0..KEYS {
        let key = format!("ordered/k{i}");
        subscribers.push(ztimeout!(p.r.declare_subscriber(&key)).unwrap());
        ztimeout!(p.r.put(&key, "x")).unwrap();
    }
    eventually("every first use received", || {
        received.load(Ordering::Relaxed) == warm_up + KEYS
    })
    .await;
    let (_, changed, ids_after) = face_of(&p.r, p.zid_s).unwrap();
    assert!(!changed);
    assert!(
        ids_after >= ids_before + KEYS,
        "R declared {} new ids to S, expected at least {KEYS}",
        ids_after - ids_before
    );

    // the reverse link joins (admission unchanged); both faces report it, and keep their ids
    p.reverse_link().await;
    eventually("both faces report the change", || {
        face_of(&p.r, p.zid_s).is_some_and(|f| f.1) && face_of(&p.s, p.zid_r).is_some_and(|f| f.1)
    })
    .await;
    assert_eq!(face_of(&p.r, p.zid_s).map(|f| f.0), Some(false));
    assert_eq!(face_of(&p.s, p.zid_r).map(|f| f.0), Some(false));
}

/// Control: a face that uses no ids (negotiated multilink) reports nothing when a link joins.
#[cfg(feature = "transport_multilink")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_a_face_without_ids_reports_nothing_when_a_link_joins() {
    let p = pair(2).await;
    assert_eq!(
        face_of(&p.r, p.zid_s).map(|f| (f.0, f.1)),
        Some((true, false))
    );
    p.reverse_link().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        face_of(&p.r, p.zid_s).map(|f| (f.0, f.1)),
        Some((true, false))
    );
    assert_eq!(
        face_of(&p.s, p.zid_r).map(|f| (f.0, f.1)),
        Some((true, false))
    );
}
