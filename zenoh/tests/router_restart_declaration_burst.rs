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

//! A router that connects to another router and holds many entries must keep
//! its link when the other router restarts.
//!
//! When the other router comes back, the connecting router recomputes its
//! routing trees and declares to the new neighbour the entries it is the
//! source of for that tree, synchronously and under the routing tables lock.
//! A declaration is never dropped: when the link's queue is full, the push
//! waits for room, up to `wait_before_close`, and closes the transport if
//! none appears.
//!
//! The failure this guards against: the socket of a link that a router opened
//! itself was registered with the runtime the connection was made from
//! (`Net`, one worker by default), and only that runtime's I/O driver tells
//! the link's TX task that the socket can be written again. The tree
//! computation waited on that runtime's only worker, so the wake-up was not
//! delivered: the TX task stopped after its first short write, the push gave
//! up after `wait_before_close`, the transport was closed, and every new
//! transport repeated the same burst.
//!
//! Preconditions this test sets itself:
//! - the `Net` runtime has exactly one worker and no hand-over, set before any
//!   thread is started and checked (nextest runs each test in a process of its
//!   own; this file holds a single test);
//! - the connecting socket's send buffer is fixed at 45 KiB (a value measured
//!   on a production link); on loopback Linux otherwise grows it to several
//!   megabytes and the burst never meets a full socket.
//!
//! The trigger depends on Linux's handling of `SO_SNDBUF`; the test runs on
//! Linux only. The trigger is a timing-dependent burst: a run on code with the
//! defect can pass when the peer drains fast enough. `unicast_outbound_readiness`
//! in `zenoh-transport` checks the mechanism itself, without a router, with its
//! preconditions observed before its deadline is applied.

#![cfg(all(feature = "transport_tcp", target_os = "linux"))]

use std::{
    net::TcpListener,
    time::{Duration, Instant},
};

use zenoh::{handlers::FifoChannel, Config, Session};

const ENTRIES: usize = 6000;
// The connecting router's send buffer to the other router.
const SNDBUF: usize = 46080;
// Time the other router gets to learn every entry after it restarted.
const CONVERGE: Duration = Duration::from_secs(10);
// Time the link must then stay up (several `wait_before_close` periods).
const HOLD: Duration = Duration::from_secs(6);
// The whole test, set-up and teardown included; the runner's timeout stays the last guard.
const TEST_TIMEOUT: Duration = Duration::from_secs(90);
const OPEN_ATTEMPTS: usize = 20;
const INNER_ZID: &str = "a1f1a9a1f1a9a1f1a9a1f1a9a1";
const BRIDGE_ZID: &str = "b1f1a9b1f1a9b1f1a9b1f1a9b1";

fn key(i: usize) -> String {
    format!(
        "burst/node-{:04}/default/service/remote/storage/list_files_in_range/{i}",
        i % 240
    )
}

fn router(zid: &str) -> Config {
    let mut config = Config::default();
    config.insert_json5("mode", "\"router\"").unwrap();
    config.insert_json5("id", &format!("\"{zid}\"")).unwrap();
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    config
        .insert_json5(
            "transport/link/tx/queue/congestion_control/block/wait_before_close",
            "2000000",
        )
        .unwrap();
    config
}

/// Opens the inner router on `port`, or on a free port when `port` is `None`.
/// A free port is found by binding port 0, so another process may take it
/// before the router binds it: the open is retried a bounded number of times.
async fn open_inner(port: Option<u16>) -> (Session, u16) {
    let mut last = String::new();
    for _ in 0..OPEN_ATTEMPTS {
        let port = port.unwrap_or_else(|| {
            TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        });
        let mut config = router(INNER_ZID);
        config
            .insert_json5("listen/endpoints", &format!("[\"tcp/127.0.0.1:{port}\"]"))
            .unwrap();
        match zenoh::open(config).await {
            Ok(session) => return (session, port),
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("the inner router could not listen after {OPEN_ATTEMPTS} attempts: {last}");
}

/// Entries of the burst that `router` knows of. A router answers this query
/// from its own table while the query is issued, so the channel must hold
/// every reply.
async fn listed(router: &Session) -> usize {
    match router
        .liveliness()
        .get("burst/**")
        .with(FifoChannel::new(2 * ENTRIES))
        .timeout(Duration::from_secs(5))
        .await
    {
        Ok(replies) => {
            let mut n = 0;
            while let Ok(reply) = replies.recv_async().await {
                if reply.result().is_ok() {
                    n += 1;
                }
            }
            n
        }
        Err(_) => 0,
    }
}

async fn linked(router: &Session, other: &str) -> bool {
    router
        .info()
        .routers_zid()
        .await
        .any(|z| z.to_string() == other)
}

/// Waits until `router` lists every entry; a complete listing counts only if
/// it ended within `budget`. Returns how long it took, or the last count.
async fn converge(router: &Session, budget: Duration) -> Result<Duration, usize> {
    let start = Instant::now();
    loop {
        let n = listed(router).await;
        let took = start.elapsed();
        if n == ENTRIES && took <= budget {
            return Ok(took);
        }
        if took >= budget {
            return Err(n);
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[test]
fn a_router_holding_many_entries_keeps_its_link_when_the_other_router_restarts() {
    // The condition under test: one worker on the `Net` runtime, no hand-over,
    // whatever the environment says. Set before any thread exists.
    std::env::set_var("ZENOH_RUNTIME", "(net: (worker_threads: 1))");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        zenoh::init_log_from_env_or("error");
        assert_eq!(
            zenoh_runtime::ZRuntime::Net.metrics().num_workers(),
            1,
            "precondition: the Net runtime must have one worker"
        );
        tokio::time::timeout(TEST_TIMEOUT, run())
            .await
            .expect("the test did not finish within its deadline")
    });
}

async fn run() {
    let (inner, inner_port) = open_inner(None).await;

    // The bridge connects to the inner router and is the source of the entries
    // (liveliness tokens declared on its own session).
    let mut bridge_config = router(BRIDGE_ZID);
    bridge_config
        .insert_json5(
            "connect",
            &format!(
                r#"{{
                    endpoints: ["tcp/127.0.0.1:{inner_port}#so_sndbuf={SNDBUF}"],
                    timeout_ms: {{ router: -1 }},
                    exit_on_failure: {{ router: false }},
                    retry: {{ period_init_ms: 100, period_max_ms: 1000, period_increase_factor: 2 }},
                }}"#
            ),
        )
        .unwrap();
    let bridge = zenoh::open(bridge_config).await.unwrap();
    let mut tokens = Vec::with_capacity(ENTRIES);
    for i in 0..ENTRIES {
        tokens.push(bridge.liveliness().declare_token(key(i)).await.unwrap());
    }

    if let Err(n) = converge(&inner, Duration::from_secs(30)).await {
        panic!("before the restart the inner router lists {n} of {ENTRIES} entries");
    }

    // Restart of the inner router: same id, same port.
    inner.close().await.unwrap();
    drop(inner);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let (inner, _) = open_inner(Some(inner_port)).await;

    let converged = converge(&inner, CONVERGE).await;
    let linked_now = linked(&inner, BRIDGE_ZID).await;

    // The link then stays up and the table stays complete.
    let mut gaps = 0;
    let mut after = 0;
    if converged.is_ok() {
        let start = Instant::now();
        while start.elapsed() < HOLD {
            if !linked(&inner, BRIDGE_ZID).await {
                gaps += 1;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        after = listed(&inner).await;
    }

    drop(tokens);
    bridge.close().await.unwrap();
    inner.close().await.unwrap();

    let took = match converged {
        Ok(took) => took,
        Err(n) => panic!(
            "{CONVERGE:?} after its restart the inner router lists {n} of {ENTRIES} entries \
             of the bridge: the bridge's link to it does not carry the declaration burst \
             (bridge linked then: {linked_now})"
        ),
    };
    assert!(
        gaps == 0 && after == ENTRIES,
        "after the inner router learnt every entry ({took:?} after its restart), the bridge \
         was missing from its routers in {gaps} polls of {HOLD:?} and it lists {after} of \
         {ENTRIES} entries"
    );
}
