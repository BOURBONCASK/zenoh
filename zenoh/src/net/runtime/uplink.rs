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

//! Admission of the north remote of a leaf router (`gateway.north.mode: "client"`).
//!
//! The hat of a `client` north region has one north face. A leaf router has several ways to get
//! a second north remote: more than one endpoint leads north, or it reconnects, to another
//! remote, as soon as its uplink loses its link, which is before the transport of that uplink is
//! closed. [`NorthAdmission`] decides, atomically, which remote owns the north region:
//!
//! + while the owner has a link, any other candidate is refused;
//! + two candidates that complete at the same time cannot refuse each other: the first to ask
//!   becomes the owner at once, before its face is created;
//! + once the owner has lost its last link, or once its transport starts being deleted, it is
//!   _closing_, and the next candidate takes over without waiting for the close of the old
//!   transport to complete, however long that takes. The caller closes the face of the previous
//!   owner before it creates the new one.

use std::sync::{Mutex, RwLock, RwLockReadGuard};

use tokio::sync::Notify;
use zenoh_protocol::core::ZenohIdProto;

/// Identifies one admission: the same remote gets a new one each time it is admitted.
pub(crate) type NorthTicket = u64;

struct Owner<S> {
    ticket: NorthTicket,
    zid: ZenohIdProto,
    /// The owner has lost its last link or is being deleted: its transport is closing.
    closing: bool,
    /// What the caller needs to close the face of the owner (see [`NorthAdmission::bind`]).
    session: Option<S>,
}

struct State<S> {
    owner: Option<Owner<S>>,
    next_ticket: NorthTicket,
}

/// The outcome of a granted admission.
pub(crate) struct Granted<S> {
    pub(crate) ticket: NorthTicket,
    /// The previous owner, which is closing: its face must be closed before the face of the new
    /// owner is created.
    pub(crate) previous: Option<S>,
}

/// The remote that owns the north region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NorthOwner {
    pub(crate) zid: ZenohIdProto,
    pub(crate) closing: bool,
}

pub(crate) struct NorthAdmission<S> {
    state: Mutex<State<S>>,
    /// Notified when the north region gets vacant (no owner, or a closing one).
    vacant: Notify,
}

impl<S> Default for NorthAdmission<S> {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                owner: None,
                next_ticket: 0,
            }),
            vacant: Notify::new(),
        }
    }
}

impl<S> NorthAdmission<S> {
    /// Asks for the north region on behalf of `zid`.
    ///
    /// Granted if there is no owner, or if the owner is closing. Refused, with the owner,
    /// otherwise.
    pub(crate) fn admit(&self, zid: ZenohIdProto) -> Result<Granted<S>, NorthOwner> {
        let mut state = self.state.lock().unwrap();
        let previous = match state.owner.take() {
            Some(owner) if !owner.closing => {
                let refused = NorthOwner {
                    zid: owner.zid,
                    closing: false,
                };
                state.owner = Some(owner);
                return Err(refused);
            }
            Some(owner) => owner.session,
            None => None,
        };
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        state.owner = Some(Owner {
            ticket,
            zid,
            closing: false,
            session: None,
        });
        Ok(Granted { ticket, previous })
    }

    /// Attaches to the admission `ticket` what a later owner needs to close this one's face.
    pub(crate) fn bind(&self, ticket: NorthTicket, session: S) {
        let mut state = self.state.lock().unwrap();
        if let Some(owner) = state.owner.as_mut().filter(|o| o.ticket == ticket) {
            owner.session = Some(session);
        }
    }

    /// The transport of admission `ticket` is going away: it has lost its last link, or it is
    /// being deleted. Returns `true` if `ticket` is the owner and was not closing yet.
    pub(crate) fn closing(&self, ticket: NorthTicket) -> bool {
        let mut state = self.state.lock().unwrap();
        match state.owner.as_mut().filter(|o| o.ticket == ticket) {
            Some(owner) if !owner.closing => {
                owner.closing = true;
                drop(state);
                self.vacant.notify_waiters();
                true
            }
            _ => false,
        }
    }

    /// The transport of admission `ticket` is closed, or was never set up. Does nothing if the
    /// north region has been taken over since. Returns `true` if `ticket` was the owner.
    pub(crate) fn release(&self, ticket: NorthTicket) -> bool {
        let mut state = self.state.lock().unwrap();
        if state.owner.as_ref().is_some_and(|o| o.ticket == ticket) {
            state.owner = None;
            drop(state);
            self.vacant.notify_waiters();
            true
        } else {
            false
        }
    }

    pub(crate) fn owner(&self) -> Option<NorthOwner> {
        self.state
            .lock()
            .unwrap()
            .owner
            .as_ref()
            .map(|o| NorthOwner {
                zid: o.zid,
                closing: o.closing,
            })
    }

    fn is_vacant(&self) -> bool {
        !matches!(self.owner(), Some(owner) if !owner.closing)
    }

    /// Waits until a candidate would be admitted.
    pub(crate) async fn wait_vacant(&self) {
        loop {
            let notified = self.vacant.notified();
            tokio::pin!(notified);
            // registers for the notification before the check, not to miss one in between
            notified.as_mut().enable();
            if self.is_vacant() {
                return;
            }
            notified.await;
        }
    }
}

/// Orders the routing of the messages of a remote with the closing of its routing face.
///
/// The face of the north remote of a leaf router is closed as soon as the next remote takes
/// over, while the transport of the old one may still deliver messages:
///
/// + a message is routed with [`RoutingGate::enter`] held, to its end, with everything it sends
///   to the other faces;
/// + [`RoutingGate::close`] waits for the messages that are being routed, closes the face, and
///   no message enters afterwards. What the closing of the face withdraws is then sent after
///   what those messages declared, never before.
///
/// Both waits can be long (a message is routed towards a link that is congested, the closing
/// waits for the tasks of the face), and both are made by threads that work for a runtime: the
/// connector that admits the next remote runs on the only worker of the `net` runtime, the
/// messages on the workers of the `rx` runtime. A worker that waited here as it is would stop
/// everything else its runtime does: its tasks, among them those the closing of a face waits
/// for, its timers, and the reads of every link that was opened from that runtime. The waits
/// are therefore made as blocking sections of the runtime ([`blocking`]), which gives the
/// other tasks of the worker to another thread meanwhile.
pub(crate) struct RoutingGate {
    /// Whether the face was closed. Locked for reading while a message is routed, for writing
    /// while the face is being closed.
    closed: RwLock<bool>,
}

/// A message is being routed: the face is not closed before this is dropped.
pub(crate) struct Routing<'a> {
    _open: RwLockReadGuard<'a, bool>,
}

impl Default for RoutingGate {
    fn default() -> Self {
        Self {
            closed: RwLock::new(false),
        }
    }
}

impl RoutingGate {
    /// To be held while a message is routed. `None` if the face is closed: the message must be
    /// dropped. Waits for a closing that is in progress, and then returns `None`.
    pub(crate) fn enter(&self) -> Option<Routing<'_>> {
        let closed = match self.closed.try_read() {
            Ok(closed) => closed,
            Err(_) => blocking(|| self.closed.read().unwrap()),
        };
        (!*closed).then_some(Routing { _open: closed })
    }

    /// Waits for the messages that are being routed, then runs `close`, once: a later call, or
    /// one that waited for this one, runs nothing. Returns when the face is closed, whoever
    /// closed it.
    pub(crate) fn close(&self, close: impl FnOnce()) {
        let mut closed = match self.closed.try_write() {
            Ok(closed) => closed,
            Err(_) => blocking(|| self.closed.write().unwrap()),
        };
        if !*closed {
            close();
            *closed = true;
        }
    }
}

/// Runs `wait`, which may block the calling thread for long. If that thread is a worker of a
/// runtime, the runtime goes on meanwhile with another thread.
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
            mpsc, Arc, Barrier,
        },
        time::Duration,
    };

    use zenoh_protocol::core::ZenohIdProto;

    use super::{NorthAdmission, RoutingGate};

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
        let gate = RoutingGate::default();
        assert!(gate.enter().is_some());
        assert!(gate.enter().is_some());

        let mut closings = 0;
        gate.close(|| closings += 1);
        gate.close(|| closings += 1);

        assert_eq!(closings, 1);
        assert!(gate.enter().is_none());
    }

    /// The closing waits for a message that is being routed, on the only worker of a runtime:
    /// that runtime runs its other tasks and its timers meanwhile, and the face is closed
    /// after the message, not before.
    #[test]
    fn a_closing_that_waits_for_a_message_does_not_stop_its_runtime() {
        let runtime = one_worker();
        let gate = Arc::new(RoutingGate::default());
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
        // time for the closing to wait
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
        let gate = Arc::new(RoutingGate::default());

        // another thread closes the face, and takes its time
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
        closer.join().unwrap();
        let routed = runtime.block_on(message).unwrap();
        assert!(!routed, "a message was routed after the face was closed");
    }

    fn zid(id: u8) -> ZenohIdProto {
        ZenohIdProto::try_from([id, 1]).unwrap()
    }

    #[test]
    fn a_second_remote_is_refused_while_the_owner_has_a_link() {
        let north = NorthAdmission::<&str>::default();
        north.admit(zid(1)).ok().unwrap();

        let refused = north.admit(zid(2)).err().unwrap();

        assert_eq!((refused.zid, refused.closing), (zid(1), false));
        assert_eq!(north.owner().unwrap().zid, zid(1));
    }

    /// Two candidates that complete at the same time: exactly one is admitted, in every round.
    #[test]
    fn two_simultaneous_candidates_do_not_refuse_each_other() {
        for round in 0..200 {
            let north = Arc::new(NorthAdmission::<()>::default());
            let barrier = Arc::new(Barrier::new(2));
            let candidates = [1, 2].map(|id| {
                let (north, barrier) = (north.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    north.admit(zid(id)).is_ok()
                })
            });

            let admitted = candidates
                .into_iter()
                .map(|c| c.join().unwrap())
                .filter(|admitted| *admitted)
                .count();

            assert_eq!(admitted, 1, "round {round}");
            assert!(north.owner().is_some_and(|o| !o.closing));
        }
    }

    /// The owner lost its link and the close of its transport is delayed: the next candidate
    /// is admitted at once and is handed the previous owner. The late close of the old
    /// transport does not release the new owner.
    #[test]
    fn a_closing_owner_is_taken_over_without_waiting_for_its_close() {
        let north = NorthAdmission::<&str>::default();
        let old = north.admit(zid(1)).ok().unwrap();
        north.bind(old.ticket, "old");
        north.closing(old.ticket);
        assert!(north.owner().unwrap().closing);

        let new = north.admit(zid(2)).ok().unwrap();
        assert_eq!(new.previous, Some("old"));
        north.bind(new.ticket, "new");

        // the delayed close of the old transport
        assert!(!north.release(old.ticket));
        assert_eq!(
            north.owner().map(|o| (o.zid, o.closing)),
            Some((zid(2), false))
        );
        // a third remote is refused: the new owner has its link
        assert!(north.admit(zid(3)).is_err());
        assert!(north.release(new.ticket));
        assert!(north.owner().is_none());
    }

    /// The same remote comes back while its previous transport is closing.
    #[test]
    fn the_same_remote_is_admitted_again_with_a_new_ticket() {
        let north = NorthAdmission::<&str>::default();
        let first = north.admit(zid(1)).ok().unwrap();
        north.closing(first.ticket);

        let second = north.admit(zid(1)).ok().unwrap();

        assert_ne!(first.ticket, second.ticket);
        assert!(!north.release(first.ticket));
        assert!(north.owner().is_some());
    }

    /// A candidate that was admitted and whose transport was never set up frees the region.
    #[test]
    fn a_released_admission_frees_the_north_region() {
        let north = NorthAdmission::<()>::default();
        let granted = north.admit(zid(1)).ok().unwrap();

        assert!(north.release(granted.ticket));

        assert!(north.admit(zid(2)).is_ok());
    }

    /// A connector that waits for the north region to be vacant is woken when the owner loses
    /// its link, not only when its transport is closed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn waiters_are_woken_when_the_owner_loses_its_link() {
        let north = Arc::new(NorthAdmission::<()>::default());
        tokio::time::timeout(Duration::from_secs(5), north.wait_vacant())
            .await
            .expect("no owner: vacant");
        let granted = north.admit(zid(1)).ok().unwrap();
        let waiter = tokio::spawn({
            let north = north.clone();
            async move { north.wait_vacant().await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished());

        north.closing(granted.ticket);

        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("woken by the loss of the link")
            .unwrap();
    }
}
