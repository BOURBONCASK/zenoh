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

//! A router releases the sessions that closed, also when another session still declares
//! entities on their keys. Read through the router's own `transports_opened` gauge, which is
//! decremented only when the router lets go of the transport's statistics.
#![cfg(feature = "stats")]

use std::time::{Duration, Instant};

use zenoh::{Session, Wait};
use zenoh_config::WhatAmI;
use zenoh_core::ztimeout;
use zenoh_link::EndPoint;
use zenoh_test::get_locators_from_session;

const TIMEOUT: Duration = Duration::from_secs(60);
const KEY: &str = "test/closed_session/shared";
const SHORT_SESSIONS: usize = 40;

async fn open_router() -> (Session, EndPoint) {
    let mut c = zenoh_config::Config::default();
    c.set_mode(Some(WhatAmI::Router)).unwrap();
    c.listen
        .endpoints
        .set(vec!["tcp/127.0.0.1:0".parse::<EndPoint>().unwrap()])
        .unwrap();
    c.scouting.multicast.set_enabled(Some(false)).unwrap();
    c.adminspace.set_enabled(true).unwrap();
    c.adminspace.permissions.set_read(true).unwrap();
    let router = ztimeout!(zenoh::open(c)).unwrap();
    let endpoint = get_locators_from_session(&router)
        .await
        .into_iter()
        .find(|ep| ep.to_string().starts_with("tcp/"))
        .unwrap();
    (router, endpoint)
}

async fn open_session(mode: WhatAmI, endpoint: &EndPoint) -> Session {
    let mut c = zenoh_config::Config::default();
    c.set_mode(Some(mode)).unwrap();
    c.listen.endpoints.set(vec![]).unwrap();
    c.connect
        .endpoints
        .set(vec![endpoint.clone().into()])
        .unwrap();
    c.scouting.multicast.set_enabled(Some(false)).unwrap();
    c.scouting.gossip.set_enabled(Some(false)).unwrap();
    ztimeout!(zenoh::open(c)).unwrap()
}

/// The value of the router's `transports_opened` gauge.
async fn transports_opened(router: &Session) -> f64 {
    let zid = router.zid();
    let reply = router
        .get(format!(
            "@/{zid}/router/metrics?compression=false;descriptors=false;per_transport=false;per_link=false;per_key=false"
        ))
        .await
        .unwrap()
        .into_iter()
        .next()
        .expect("the router answers its metrics");
    let text = reply
        .result()
        .unwrap()
        .payload()
        .try_to_string()
        .unwrap()
        .into_owned();
    text.lines()
        .find_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let name = series.split('{').next()?;
            name.ends_with("transports_opened")
                .then(|| value.trim().parse().ok())
                .flatten()
        })
        .unwrap_or_else(|| panic!("no transports_opened gauge in:\n{text}"))
}

/// Returns once the router has processed what `session` sent before: the session sends its
/// declarations (control priority) before this query (data priority) on the same link, and the
/// router handles a link's messages in order, so its reply comes after it handled them.
async fn router_has_processed(session: &Session, router: zenoh::session::ZenohId) {
    let replies = session
        .get(format!("@/{router}/router"))
        .timeout(TIMEOUT)
        .await
        .unwrap();
    assert!(
        replies.into_iter().next().is_some(),
        "the router answers its admin space"
    );
}

async fn settled_transports_opened(router: &Session, expected: f64) -> f64 {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let value = transports_opened(router).await;
        if value == expected || Instant::now() > deadline {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn router_releases_sessions_closed_while_another_session_owns_their_keys() {
    zenoh_util::init_log_from_env_or("error");
    let (router, endpoint) = open_router().await;

    let owner = open_session(WhatAmI::Client, &endpoint).await;
    let _sub = owner.declare_subscriber(KEY).wait().unwrap();
    let _qabl = owner.declare_queryable(KEY).wait().unwrap();
    let _token = owner.liveliness().declare_token(KEY).wait().unwrap();
    assert_eq!(settled_transports_opened(&router, 1.0).await, 1.0);
    // the short sessions must find the owner's entities in the router: without this, a router
    // that handles the owner's declarations late lets every short session be the last owner
    router_has_processed(&owner, router.zid()).await;

    for i in 0..SHORT_SESSIONS {
        let mode = if i % 2 == 0 {
            WhatAmI::Client
        } else {
            WhatAmI::Peer
        };
        let session = open_session(mode, &endpoint).await;
        let sub = session.declare_subscriber(KEY).wait().unwrap();
        let qabl = session.declare_queryable(KEY).wait().unwrap();
        let token = session.liveliness().declare_token(KEY).wait().unwrap();
        if i % 4 < 2 {
            // undeclared before the session closes, as when the application drops them first
            sub.undeclare().wait().unwrap();
            qabl.undeclare().wait().unwrap();
            token.undeclare().wait().unwrap();
            router_has_processed(&session, router.zid()).await;
            ztimeout!(session.close()).unwrap();
        } else {
            // still declared when the session closes
            router_has_processed(&session, router.zid()).await;
            ztimeout!(session.close()).unwrap();
            drop((sub, qabl, token));
        }
    }

    let opened = settled_transports_opened(&router, 1.0).await;
    assert_eq!(
        opened,
        1.0,
        "the router still counts {} of {SHORT_SESSIONS} closed sessions",
        opened - 1.0
    );

    ztimeout!(owner.close()).unwrap();
    ztimeout!(router.close()).unwrap();
}
