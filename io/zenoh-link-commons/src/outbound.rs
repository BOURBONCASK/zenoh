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

//! Registration of outbound TCP sockets with the TX runtime.
//!
//! Tokio delivers a socket's readiness ("readable", "writable again") through
//! the I/O driver of the runtime that is current when the socket is
//! registered. Links are opened from tasks of the `Net` runtime (one worker by
//! default), whose workers also run code that waits synchronously: routing
//! under the tables lock, query clean-up, the replay of declarations to a new
//! face, pushes of blocking messages into a full transmission queue. While
//! every `Net` worker waits, nothing polls `Net`'s driver, so a link whose TX
//! task waits for its socket to become writable again is never woken, and a
//! push waiting for that TX task gives up after `wait_before_close` and closes
//! the transport.
//!
//! The TX runtime runs the links' transmission tasks and none of the routing
//! code, so registering with TX removes that dependency on routing. TX can
//! still be held up: by a long synchronous poll (compressing a batch), or by
//! the drain of a cancelled link's queue, which takes the queue's lock with a
//! blocking call and so waits for a producer that holds that lock while it
//! waits for room, up to that push's deadline. A socket registered with TX
//! waits for those too.
//!
//! The helpers make TX the current runtime only around the calls that register
//! a socket. Everything else keeps running in the caller's task: cancelling
//! the caller cancels the connection attempt, and errors and panics surface
//! there as before.
//!
//! QUIC links are not moved: their socket is read and written by QUIC's
//! endpoint and connection drivers, tasks of the runtime that creates them,
//! and moving those to TX would make the link's receive processing and timers
//! wait whenever TX waits. A QUIC link whose drivers run on `Net` is exposed to
//! the same defect only when a burst outgrows its flow-control window.

use std::future::Future;

use zenoh_runtime::ZRuntime;

/// Runs `f` with the TX runtime as the current Tokio runtime: a socket that
/// `f` registers belongs to TX. So would any task or timer that `f` creates.
pub fn with_tx_runtime<R>(f: impl FnOnce() -> R) -> R {
    let _guard = ZRuntime::TX.enter();
    f()
}

/// Awaits `future` in the caller's task, with the TX runtime as the current
/// Tokio runtime while it is polled: a socket that the future registers
/// belongs to TX. So would any task or timer that it creates.
pub async fn in_tx_runtime<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        let _guard = ZRuntime::TX.enter();
        future.as_mut().poll(cx)
    })
    .await
}
