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

//! Orders the routing of the messages of a unicast session with the closing of its face.

use std::sync::{RwLock, RwLockReadGuard};

/// Orders the routing of the messages of a session with the closing of its routing face.
///
/// A transport may give a message to its session after the closing of the session's face, or
/// while it runs: a read task that took the session's callback before the transport was deleted
/// still calls it, whatever deleted the transport (several teardowns of one transport, a link
/// removal that waits for its reader while another deletion runs, a read task that is not
/// awaited). A declaration routed on a closed face is registered and propagated, and nothing
/// withdraws it: the face is closed once.
///
/// + a message is routed with [`SessionGate::enter`] held, to its end, with everything it sends
///   to the other faces;
/// + [`SessionGate::close`] waits for the messages that are being routed, closes the face once,
///   and no message enters afterwards. What the closing of the face withdraws is then sent after
///   what those messages declared, never before.
///
/// The closing waits only for a message that is being routed; it waits for no read task. Both
/// waits are made as blocking sections of the runtime ([`blocking`]): the thread that waits may
/// be a worker of a runtime, whose other tasks and timers go on with another thread meanwhile.
#[derive(Default)]
pub(crate) struct SessionGate {
    /// Whether the face was closed. Locked for reading while a message is routed, for writing
    /// while the face is being closed.
    closed: RwLock<bool>,
    /// Messages refused because the face was closed (tests only).
    #[cfg(test)]
    pub(super) refused: std::sync::atomic::AtomicUsize,
}

/// A message is being routed: the face is not closed before this is dropped.
pub(crate) struct Routing<'a> {
    _open: RwLockReadGuard<'a, bool>,
}

impl SessionGate {
    /// To be held while a message is routed. `None` if the face is closed: the message must be
    /// dropped. Waits for a closing that is in progress, and then returns `None`.
    pub(crate) fn enter(&self) -> Option<Routing<'_>> {
        let closed = match self.closed.try_read() {
            Ok(closed) => closed,
            Err(_) => blocking(|| self.closed.read().unwrap_or_else(|e| e.into_inner())),
        };
        #[cfg(test)]
        if *closed {
            self.refused
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        (!*closed).then_some(Routing { _open: closed })
    }

    /// Waits for the messages that are being routed, then runs `close`, once: a later call, or
    /// one that waited for this one, runs nothing. Returns whether this call ran `close`.
    pub(crate) fn close(&self, close: impl FnOnce()) -> bool {
        let mut closed = match self.closed.try_write() {
            Ok(closed) => closed,
            Err(_) => blocking(|| self.closed.write().unwrap_or_else(|e| e.into_inner())),
        };
        if *closed {
            return false;
        }
        close();
        *closed = true;
        true
    }
}

/// Runs `wait`, which may block the calling thread for long. If that thread is a worker of a
/// multi-threaded runtime, the runtime goes on meanwhile with another thread.
fn blocking<T>(wait: impl FnOnce() -> T) -> T {
    use tokio::runtime::{Handle, RuntimeFlavor};

    match Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(wait)
        }
        _ => wait(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc, Arc,
        },
        time::Duration,
    };

    use super::SessionGate;

    /// A runtime as constrained as the `net` runtime: one worker.
    fn one_worker() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    }

    /// Whether `runtime` still runs a task and a timer, within 5 s.
    fn still_runs(runtime: &tokio::runtime::Runtime) -> bool {
        let (done, is_done) = mpsc::channel();
        runtime.spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let _ = done.send(());
        });
        is_done.recv_timeout(Duration::from_secs(5)).is_ok()
    }

    #[test]
    fn a_message_is_routed_until_the_face_is_closed_and_not_after() {
        let gate = SessionGate::default();
        assert!(gate.enter().is_some());
        assert!(gate.enter().is_some());

        let mut closings = 0;
        assert!(gate.close(|| closings += 1));
        assert!(!gate.close(|| closings += 1));

        assert_eq!(closings, 1);
        assert!(gate.enter().is_none());
    }

    /// The closing waits for a message that is being routed, on the only worker of a runtime:
    /// that runtime runs its other tasks and its timers meanwhile, and the face is closed after
    /// the message, not before.
    #[test]
    fn a_closing_that_waits_for_a_message_does_not_stop_its_runtime() {
        let runtime = one_worker();
        let gate = Arc::new(SessionGate::default());
        let routed = Arc::new(AtomicBool::new(false));
        let routing = gate.enter().unwrap();

        let (asked, is_asked) = mpsc::channel();
        let closing = runtime.spawn({
            let (gate, routed) = (gate.clone(), routed.clone());
            async move {
                asked.send(()).unwrap();
                let mut routed_before = false;
                gate.close(|| routed_before = routed.load(Ordering::SeqCst));
                routed_before
            }
        });
        is_asked.recv_timeout(Duration::from_secs(5)).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(!closing.is_finished());
        assert!(
            still_runs(&runtime),
            "the closing stopped the runtime of the thread that asks for it"
        );
        assert!(!closing.is_finished());

        routed.store(true, Ordering::SeqCst);
        drop(routing);
        let routed_before = runtime.block_on(closing).unwrap();
        assert!(routed_before, "the face was closed before the message");
        assert!(gate.enter().is_none());
    }

    /// A message that comes while the face is being closed waits on the only worker of a
    /// runtime: that runtime goes on, and the message is dropped.
    #[test]
    fn a_message_that_waits_for_a_closing_does_not_stop_its_runtime() {
        let runtime = one_worker();
        let gate = Arc::new(SessionGate::default());

        let (closing_started, is_closing) = mpsc::channel();
        let (end_closing, closing_may_end) = mpsc::channel::<()>();
        let closer = std::thread::spawn({
            let gate = gate.clone();
            move || {
                gate.close(|| {
                    closing_started.send(()).unwrap();
                    closing_may_end.recv().unwrap();
                })
            }
        });
        is_closing.recv_timeout(Duration::from_secs(5)).unwrap();

        let (asked, is_asked) = mpsc::channel();
        let message = runtime.spawn({
            let gate = gate.clone();
            async move {
                asked.send(()).unwrap();
                gate.enter().is_some()
            }
        });
        is_asked.recv_timeout(Duration::from_secs(5)).unwrap();
        std::thread::sleep(Duration::from_millis(100));
        assert!(!message.is_finished());
        assert!(
            still_runs(&runtime),
            "the message stopped the runtime of the thread that carries it"
        );

        end_closing.send(()).unwrap();
        assert!(closer.join().unwrap());
        let routed = runtime.block_on(message).unwrap();
        assert!(!routed, "a message was routed after the face was closed");
    }
}
