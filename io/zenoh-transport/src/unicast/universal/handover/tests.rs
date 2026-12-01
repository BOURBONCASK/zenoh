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

//! The contract of the hand-over sender: order, age, capacity, life cycle.
//!
//! The tests drive the sender by hand: they decide when a batch is taken, when its write
//! completes and what time it is. What the peer would deliver is read back with
//! [`TestReceiver`]. No test sleeps to wait for the sender.

use std::{
    any::Any,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use zenoh_protocol::{
    core::{Bits, CongestionControl, ExprId, Priority, Reliability, WireExpr},
    network::{
        declare, ext, request, Declare, DeclareBody, DeclareKeyExpr, DeclareSubscriber, Mapping,
        NetworkBody, NetworkMessage, NetworkMessageExt, Push, Request, RequestId, Response,
        ResponseFinal, UndeclareKeyExpr,
    },
    transport::{PrioritySn, TransportSn},
    zenoh::{PushBody, Put, Query, Reply, RequestBody, ResponseBody},
};

use super::*;
use crate::common::{
    batch::WBatch,
    test_receiver::{Seen, TestReceiver},
};

const MTU: u16 = 1024;
const DATA: Priority = Priority::DEFAULT;
const MAX_AGE_MS: u64 = 250;
const CONTROL_MAX_AGE_MS: u64 = 1_000;
const CLOSE_MS: u64 = 2_000;

fn conf() -> HandoverConf {
    HandoverConf {
        batch: BatchConfig {
            mtu: MTU,
            is_streamed: false,
            #[cfg(feature = "transport_compression")]
            is_compression: false,
        },
        is_qos: true,
        queue_size: [2; Priority::NUM],
        data_bytes: 16 * 1024,
        large_bytes: 96 * 1024,
        reserve_min_bytes: 4 * 1024,
        reserve_max_bytes: 8 * 1024,
        max_age: Duration::from_millis(MAX_AGE_MS),
        control_max_age: Duration::from_millis(CONTROL_MAX_AGE_MS),
        wait_before_close: Duration::from_millis(CLOSE_MS),
        default_query_timeout: Duration::from_secs(10),
        batching: None,
    }
}

fn push(priority: Priority, cc: CongestionControl, size: usize, scope: ExprId) -> NetworkMessage {
    NetworkMessage::from(Push {
        wire_expr: WireExpr {
            scope,
            suffix: "k".into(),
            mapping: Mapping::Sender,
        },
        ext_qos: ext::QoSType::new(priority, cc, false),
        ..Push::from(vec![0_u8; size])
    })
}

/// A blocking publication.
fn put(priority: Priority, size: usize) -> NetworkMessage {
    push(priority, CongestionControl::Block, size, 0)
}

/// A blocking publication whose key expression uses an id declared by the sender.
fn put_key(priority: Priority, size: usize, id: ExprId) -> NetworkMessage {
    push(priority, CongestionControl::Block, size, id)
}

fn put_droppable(priority: Priority, size: usize) -> NetworkMessage {
    push(priority, CongestionControl::Drop, size, 0)
}

fn declare_body(body: DeclareBody) -> NetworkMessage {
    NetworkMessage::from(NetworkBody::Declare(Declare {
        interest_id: None,
        ext_qos: declare::ext::QoSType::DECLARE,
        ext_tstamp: None,
        ext_nodeid: declare::ext::NodeIdType::DEFAULT,
        body,
    }))
}

fn declare_key(id: ExprId) -> NetworkMessage {
    declare_body(DeclareBody::DeclareKeyExpr(DeclareKeyExpr {
        id,
        wire_expr: "some/key".into(),
    }))
}

fn undeclare_key(id: ExprId) -> NetworkMessage {
    declare_body(DeclareBody::UndeclareKeyExpr(UndeclareKeyExpr { id }))
}

fn query(rid: RequestId, timeout: Option<Duration>) -> NetworkMessage {
    NetworkMessage::from(NetworkBody::Request(Request {
        id: rid,
        wire_expr: "q".into(),
        ext_qos: ext::QoSType::new(DATA, CongestionControl::Block, false),
        ext_tstamp: None,
        ext_nodeid: request::ext::NodeIdType::DEFAULT,
        ext_target: Default::default(),
        ext_budget: None,
        ext_timeout: timeout,
        ext_ts_stack: None,
        payload: RequestBody::Query(Query {
            parameters: "p".repeat(32),
            ..Query::default()
        }),
    }))
}

fn reply(rid: RequestId, size: usize) -> NetworkMessage {
    reply_on(rid, size, "q".into())
}

/// A reply with this key expression.
fn reply_on(rid: RequestId, size: usize, wire_expr: WireExpr<'static>) -> NetworkMessage {
    NetworkMessage::from(NetworkBody::Response(Response {
        rid,
        wire_expr,
        payload: ResponseBody::Reply(Reply {
            consolidation: Default::default(),
            ext_unknown: vec![],
            payload: PushBody::Put(Put {
                payload: vec![0_u8; size].into(),
                ..Put::default()
            }),
        }),
        ext_qos: ext::QoSType::new(DATA, CongestionControl::Block, false),
        ext_tstamp: None,
        ext_respid: None,
        ext_ts_stack: None,
    }))
}

fn fin(rid: RequestId) -> NetworkMessage {
    NetworkMessage::from(NetworkBody::ResponseFinal(ResponseFinal {
        rid,
        ext_qos: ext::QoSType::new(DATA, CongestionControl::Block, false),
        ext_tstamp: None,
    }))
}

/// A sender, its task driven by hand, and the receiving end.
struct Rig {
    t0: Instant,
    pool: Arc<ProcessPool>,
    sender: Arc<Sender>,
    task: Option<SenderTask>,
    /// The batch whose write is pending.
    writing: Option<WBatch>,
    rx: TestReceiver,
    closed: Option<CloseReason>,
    flushed: bool,
}

impl Rig {
    fn new(conf: HandoverConf) -> Self {
        Self::in_pool(conf, ProcessPool::new(1 << 30)).unwrap()
    }

    fn in_pool(conf: HandoverConf, pool: Arc<ProcessPool>) -> Result<Self, ActivationError> {
        Self::make(conf, pool, true)
    }

    fn make(
        conf: HandoverConf,
        pool: Arc<ProcessPool>,
        fragmentation_markers: bool,
    ) -> Result<Self, ActivationError> {
        Self::numbered(
            conf,
            pool,
            fragmentation_markers,
            Bits::from(TransportSn::MAX),
            0,
        )
    }

    /// With sequence numbers of `resolution` that start at `initial`, as the two sides agree
    /// on when the transport is opened.
    fn numbered(
        conf: HandoverConf,
        pool: Arc<ProcessPool>,
        fragmentation_markers: bool,
        resolution: Bits,
        initial: TransportSn,
    ) -> Result<Self, ActivationError> {
        let channels = if conf.is_qos { Priority::NUM } else { 1 };
        let priorities = (0..channels)
            .map(|_| {
                let priority = TransportPriorityTx::make(resolution).unwrap();
                priority
                    .sync(PrioritySn {
                        reliable: initial,
                        best_effort: initial,
                    })
                    .unwrap();
                priority
            })
            .collect::<Vec<_>>();
        let rx = TestReceiver::new(resolution, fragmentation_markers).starting_at(initial);
        let (sender, task) = Sender::activate(conf, pool.clone(), &priorities)?;
        Ok(Self {
            t0: Instant::now(),
            pool,
            sender,
            task: Some(task),
            writing: None,
            rx,
            closed: None,
            flushed: false,
        })
    }

    fn at(&self, ms: u64) -> Instant {
        self.t0 + Duration::from_millis(ms)
    }

    fn admit(&self, msg: &NetworkMessage, ms: u64) -> Result<(), Refusal> {
        self.sender.admit(msg.as_ref(), None, self.at(ms))
    }

    /// Admits a query whose routing branch ends at `expiry_ms`.
    fn admit_until(&self, msg: &NetworkMessage, ms: u64, expiry_ms: u64) -> Result<(), Refusal> {
        let lifetime = RequestLifetime {
            expiry: self.at(expiry_ms),
            branch: None,
        };
        self.sender
            .admit(msg.as_ref(), Some(&lifetime), self.at(ms))
    }

    /// The queries reported as not sent since the last call.
    fn undelivered(&self) -> Vec<(RequestId, UndeliveredReason)> {
        self.sender
            .take_undelivered()
            .into_iter()
            .map(|u| (u.rid, u.reason))
            .collect()
    }

    /// One step at `ms`. True if the sender gave a batch: the receiver has read it, and its
    /// write is left pending until [`Rig::complete_write`].
    fn start_write(&mut self, ms: u64) -> bool {
        let now = self.at(ms);
        loop {
            match self.task.as_mut().unwrap().step(now) {
                Step::Write(batch) => {
                    assert!(self.writing.is_none(), "a batch was given during a write");
                    self.rx.read(batch.as_slice());
                    self.writing = Some(batch);
                    return true;
                }
                Step::Again => continue,
                Step::Idle(_) => return false,
                Step::Close(reason) => {
                    self.closed = Some(reason);
                    return false;
                }
                Step::Flushed => {
                    self.flushed = true;
                    return false;
                }
            }
        }
    }

    fn complete_write(&mut self, ms: u64) {
        let now = self.at(ms);
        let batch = self.writing.take().expect("no write is pending");
        self.task.as_mut().unwrap().written(batch, now);
    }

    /// Steps at `ms`, every write completing at once, until the sender gives no more batch.
    /// Returns the number of batches.
    fn pump(&mut self, ms: u64) -> usize {
        let mut batches = 0;
        while self.start_write(ms) {
            self.complete_write(ms);
            batches += 1;
        }
        batches
    }

    fn seen(&self) -> Vec<Seen> {
        assert!(self.rx.errors.is_empty(), "{:?}", self.rx.errors);
        self.rx.seen()
    }

    fn position(&self, what: &Seen) -> usize {
        let seen = self.seen();
        seen.iter()
            .position(|s| s == what)
            .unwrap_or_else(|| panic!("{what:?} was not delivered: {seen:?}"))
    }

    fn used(&self) -> usize {
        let u = self.sender.usage();
        u.data.iter().sum::<usize>() + u.large + u.reserve
    }
}

// ---------------------------------------------------------------------------------------------
// Order
// ---------------------------------------------------------------------------------------------

// Messages of one priority are delivered in the order of admission, whole and fragmented.
#[test]
fn one_priority_keeps_the_order_of_admission() {
    let mut rig = Rig::new(conf());
    let sizes = [8, 900, 5 * MTU as usize, 64, MTU as usize + 1, 17];
    for size in sizes {
        rig.admit(&put(DATA, size), 0).unwrap();
    }
    rig.pump(0);
    assert_eq!(rig.rx.put_sizes(), sizes);
    assert!(rig.rx.errors.is_empty(), "{:?}", rig.rx.errors);
    assert_eq!(rig.used(), 0);
}

// The same without fragmentation markers (a peer that did not negotiate them).
#[test]
fn a_peer_without_fragmentation_markers_reassembles() {
    let mut rig = Rig::make(conf(), ProcessPool::new(1 << 30), false).unwrap();
    let sizes = [5 * MTU as usize, 8, 3 * MTU as usize];
    for size in sizes {
        rig.admit(&put(DATA, size), 0).unwrap();
    }
    rig.pump(0);
    assert_eq!(rig.rx.put_sizes(), sizes);
    assert!(rig.rx.errors.is_empty(), "{:?}", rig.rx.errors);
}

// The sequence numbers of a priority go on from the number that was agreed when the
// transport was opened, and around the end of their range, for frames and for fragments: the
// peer takes every message, in order, in each priority.
#[test]
fn sequence_numbers_go_around_their_range_in_every_priority() {
    // One byte on the wire: seven bits.
    let resolution = Bits::U8;
    let range: usize = 1 << 7;
    let mut rig = Rig::numbered(
        HandoverConf {
            large_bytes: 1 << 20,
            ..conf()
        },
        ProcessPool::new(1 << 30),
        true,
        resolution,
        (range - 3) as TransportSn,
    )
    .unwrap();
    let priorities = [Priority::RealTime, DATA, Priority::Background];
    let mut expected = Vec::new();
    let mut batches = 0;
    for i in 0..range + 16 {
        for priority in priorities {
            // Now and then a message of several fragments, each with its own number.
            let size = if i % 16 == 3 {
                3 * MTU as usize + i
            } else {
                8 + i
            };
            rig.admit(&put(priority, size), 0).unwrap();
            expected.push((priority, size));
        }
        batches += rig.pump(0);
    }
    // Every priority has used more numbers than its range holds: one for each of its
    // frames, which no batch holds two of here, and one for each fragment.
    assert!(batches > range);
    for priority in priorities {
        let sizes = |all: Vec<(Priority, usize)>| {
            all.into_iter()
                .filter(|(p, _)| *p == priority)
                .map(|(_, size)| size)
                .collect::<Vec<_>>()
        };
        let seen = rig
            .seen()
            .into_iter()
            .filter_map(|s| match s {
                Seen::Put(p, size, _) => Some((p, size)),
                _ => None,
            })
            .collect();
        assert_eq!(sizes(seen), sizes(expected.clone()), "{priority:?}");
    }
    assert_eq!(rig.used(), 0);
}

// Without QoS there is one queue: everything is delivered in the order of admission.
#[test]
fn without_qos_everything_keeps_the_order_of_admission() {
    let mut rig = Rig::new(HandoverConf {
        is_qos: false,
        ..conf()
    });
    rig.admit(&put(DATA, 10), 0).unwrap();
    rig.admit(&declare_key(7), 0).unwrap();
    rig.admit(&put_key(DATA, 3 * MTU as usize, 7), 0).unwrap();
    rig.admit(&undeclare_key(7), 0).unwrap();
    rig.pump(0);
    assert_eq!(
        rig.seen(),
        [
            Seen::Put(DATA, 10, 0),
            Seen::DeclareKey(7),
            Seen::Put(DATA, 3 * MTU as usize, 7),
            Seen::UndeclareKey(7),
        ]
    );
}

// A control message and a message of a higher priority go out between the fragments of a large
// message of a lower priority; the large message is still delivered whole.
#[test]
fn higher_priorities_go_out_between_the_fragments_of_a_large_message() {
    let mut rig = Rig::new(conf());
    let large = 20 * MTU as usize;
    rig.admit(&put(Priority::Background, large), 0).unwrap();
    // The first fragment is written.
    assert!(rig.start_write(0));
    rig.complete_write(0);
    rig.admit(&declare_key(3), 1).unwrap();
    rig.admit(&put(Priority::RealTime, 100), 1).unwrap();
    // The next batch carries them, not the second fragment alone.
    assert!(rig.start_write(1));
    rig.complete_write(1);
    assert_eq!(
        rig.seen(),
        [Seen::DeclareKey(3), Seen::Put(Priority::RealTime, 100, 0)]
    );
    rig.pump(2);
    assert_eq!(
        rig.seen().last(),
        Some(&Seen::Put(Priority::Background, large, 0))
    );
}

// A key expression declaration is delivered before every message admitted after it, whatever
// the priority of that message.
#[test]
fn a_declaration_is_delivered_before_its_first_use() {
    for priority in [Priority::RealTime, DATA, Priority::Background] {
        let mut rig = Rig::new(conf());
        // Something of that priority is already queued in front.
        rig.admit(&put(priority, 500), 0).unwrap();
        rig.admit(&declare_key(7), 0).unwrap();
        rig.admit(&put_key(priority, 100, 7), 0).unwrap();
        rig.pump(0);
        assert!(
            rig.position(&Seen::DeclareKey(7)) < rig.position(&Seen::Put(priority, 100, 7)),
            "{:?}",
            rig.seen()
        );
    }
}

// An undeclaration is delivered after the queued messages that use its id, and does not hold
// back the control messages admitted after it.
#[test]
fn an_undeclaration_waits_for_the_queued_uses_of_its_id() {
    let mut rig = Rig::new(conf());
    // A write is pending, so that what follows stays queued.
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put_key(Priority::Background, 100, 7), 1)
        .unwrap();
    rig.admit(&undeclare_key(7), 1).unwrap();
    rig.admit(&declare_key(8), 1).unwrap();
    rig.complete_write(2);
    rig.pump(2);
    let used = rig.position(&Seen::Put(Priority::Background, 100, 7));
    assert!(
        used < rig.position(&Seen::UndeclareKey(7)),
        "{:?}",
        rig.seen()
    );
    assert!(
        rig.position(&Seen::DeclareKey(8)) < used,
        "{:?}",
        rig.seen()
    );
}

// The same when the use is a large message whose fragments are being sent.
#[test]
fn an_undeclaration_waits_for_a_use_in_emission_until_it_is_written() {
    let mut rig = Rig::new(conf());
    let large = 10 * MTU as usize;
    rig.admit(&put_key(DATA, large, 7), 0).unwrap();
    assert!(rig.start_write(0));
    rig.complete_write(0);
    rig.admit(&undeclare_key(7), 1).unwrap();
    rig.pump(1);
    assert_eq!(
        rig.seen(),
        [Seen::Put(DATA, large, 7), Seen::UndeclareKey(7)]
    );
}

// An id declared again while its undeclaration waits: no order of emission is right, the
// transport is closed.
#[test]
fn an_id_declared_again_while_its_undeclaration_waits_closes_the_transport() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put_key(DATA, 100, 7), 1).unwrap();
    rig.admit(&undeclare_key(7), 1).unwrap();
    rig.admit(&declare_key(7), 1).unwrap();
    rig.complete_write(2);
    rig.pump(2);
    assert_eq!(rig.closed, Some(CloseReason::KeyIdReuse));
}

// Replies are delivered before the final of their query. When a reply was refused, an error
// reply that says so is delivered in its place, in front of the final.
#[test]
fn dropped_replies_are_announced_before_the_final() {
    let mut rig = Rig::new(conf());
    rig.admit(&reply(5, 100), 0).unwrap();
    // Fill the budget of the priority, until a reply of the query is refused.
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    assert_eq!(rig.admit(&reply(5, 950), 0), Err(Refusal::LinkBudget));
    rig.admit(&fin(5), 0).unwrap();
    rig.pump(0);
    let seen = rig.seen();
    let last = seen.len() - 1;
    assert_eq!(seen[last], Seen::Final(5));
    assert_eq!(
        seen[last - 1],
        Seen::ReplyErr(5, REPLIES_DROPPED.to_string())
    );
    assert!(rig.position(&Seen::Reply(5)) < last - 1);
    // A query that lost nothing gets no marker.
    rig.admit(&reply(6, 100), 1).unwrap();
    rig.admit(&fin(6), 1).unwrap();
    rig.pump(1);
    let seen = rig.seen();
    assert_eq!(seen[seen.len() - 2..], [Seen::Reply(6), Seen::Final(6)]);
}

/// The key expression of the error reply that a query received: its scope and its suffix.
fn error_key(rig: &Rig, rid: RequestId) -> (ExprId, String) {
    rig.rx
        .delivered
        .iter()
        .find_map(|(_, msg)| match &msg.body {
            NetworkBody::Response(r)
                if r.rid == rid && matches!(r.payload, ResponseBody::Err(_)) =>
            {
                Some((r.wire_expr.scope, r.wire_expr.suffix.to_string()))
            }
            _ => None,
        })
        .expect("an error reply")
}

// The error reply that stands for dropped replies carries the key expression of the first of
// them: a session with a namespace and the access control let it pass where they let the
// replies pass, and drop a reply without a key. This holds for a reply that was refused and
// for one that was taken and expired. A key written relative to a declared id is not kept.
#[test]
fn dropped_replies_are_announced_with_their_key() {
    let mut rig = Rig::new(conf());
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    let refused = reply_on(5, 950, "robot/srv/first".into());
    assert_eq!(rig.admit(&refused, 0), Err(Refusal::LinkBudget));
    let refused = reply_on(5, 950, "robot/srv/second".into());
    assert_eq!(rig.admit(&refused, 0), Err(Refusal::LinkBudget));
    rig.admit(&fin(5), 0).unwrap();
    let relative = WireExpr {
        scope: 9,
        suffix: "/srv".into(),
        mapping: Mapping::Sender,
    };
    assert_eq!(
        rig.admit(&reply_on(6, 950, relative), 0),
        Err(Refusal::LinkBudget)
    );
    rig.admit(&fin(6), 0).unwrap();
    rig.pump(0);
    assert_eq!(error_key(&rig, 5), (0, "robot/srv/first".to_string()));
    assert_eq!(error_key(&rig, 6), (0, String::new()));
    assert_eq!(rig.used(), 0);

    // Taken, and not started within its age.
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&reply_on(7, 100, "robot/srv/late".into()), 0)
        .unwrap();
    rig.admit(&fin(7), 0).unwrap();
    rig.complete_write(MAX_AGE_MS + 1);
    rig.pump(MAX_AGE_MS + 1);
    let seen = rig.seen();
    assert_eq!(
        seen[seen.len() - 2..],
        [
            Seen::ReplyErr(7, REPLIES_DROPPED.to_string()),
            Seen::Final(7)
        ]
    );
    assert_eq!(error_key(&rig, 7), (0, "robot/srv/late".to_string()));
    assert_eq!(rig.used(), 0);
}

// ---------------------------------------------------------------------------------------------
// Age
// ---------------------------------------------------------------------------------------------

// A publication that has not started to be sent `max_age` after its admission is discarded;
// one that is younger is sent.
#[test]
fn an_unstarted_publication_expires_at_max_age() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put(DATA, 11), 0).unwrap();
    rig.admit(&put(DATA, 22), 100).unwrap();
    // The link gives the write back after the first publication's age, before the second's.
    rig.complete_write(MAX_AGE_MS + 1);
    rig.pump(MAX_AGE_MS + 1);
    assert_eq!(rig.rx.put_sizes(), [900, 22]);
    assert_eq!(rig.used(), 0);
}

// A query that expires unsent is never sent afterwards, and is reported once.
#[test]
fn an_expired_query_is_not_sent_and_is_reported_once() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&query(9, None), 0).unwrap();
    assert!(!rig.start_write(MAX_AGE_MS + 1));
    assert_eq!(rig.undelivered(), [(9, UndeliveredReason::Expired)]);
    rig.complete_write(MAX_AGE_MS + 2);
    rig.pump(MAX_AGE_MS + 2);
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0)]);
    assert!(rig.undelivered().is_empty());
}

// A query whose own timeout is shorter than `max_age` expires at its timeout.
#[test]
fn a_query_expires_at_its_own_timeout_when_that_is_shorter() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&query(9, Some(Duration::from_millis(50))), 0)
        .unwrap();
    rig.admit(&query(10, None), 0).unwrap();
    rig.complete_write(60);
    rig.pump(60);
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0), Seen::Request(10)]);
    assert_eq!(rig.undelivered(), [(9, UndeliveredReason::Expired)]);
}

// A message that has started is completed, however long it takes.
#[test]
fn a_started_message_is_completed_after_its_age() {
    let mut rig = Rig::new(conf());
    let large = 6 * MTU as usize;
    rig.admit(&put(DATA, large), 0).unwrap();
    let mut ms = 0;
    while rig.start_write(ms) {
        // Every write takes longer than `max_age`, and less than the close period.
        ms += MAX_AGE_MS + 50;
        rig.complete_write(ms);
    }
    assert_eq!(rig.closed, None);
    assert_eq!(rig.rx.put_sizes(), [large]);
}

// What expires behind a message that does not expire is freed, not only refunded. A large
// message is sent a fragment at a time by a link that advances; the final of a query waits
// behind it and never expires; publications come, expire behind the final, and others take the
// room that they gave back, again and again. The sender holds the messages that its budgets
// count and no other.
#[test]
fn what_expires_behind_a_final_is_freed() {
    let mut rig = Rig::new(conf());
    let large = 40 * MTU as usize;
    rig.admit(&put(DATA, large), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&fin(1), 0).unwrap();
    let mut ms = 0;
    let mut expired = 0;
    for _ in 0..20 {
        let mut admitted = 0;
        while rig.admit(&put(DATA, 100), ms).is_ok() {
            admitted += 1;
        }
        assert!(admitted > 10, "{admitted}");
        expired += admitted;
        // The link takes one more fragment, after the age of the publications and well inside
        // the close period.
        ms += MAX_AGE_MS + 1;
        rig.complete_write(ms);
        assert!(rig.start_write(ms));
        // Every step examines a bounded number of entries.
        for _ in 0..admitted / task::QUANTUM + 1 {
            assert!(!rig.start_write(ms));
        }
        assert_eq!(rig.closed, None);
        // The large message, in emission, and the final.
        assert_eq!(rig.sender.usage().entries, 2);
        assert_eq!(
            rig.task.as_ref().unwrap().nodes(),
            2,
            "the sender holds messages whose charge it gave back"
        );
    }
    assert_eq!(rig.sender.status().expired, expired);
    rig.complete_write(ms);
    rig.pump(ms);
    assert_eq!(rig.seen(), [Seen::Put(DATA, large, 0), Seen::Final(1)]);
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 0);
}

// A final is never discarded for its age.
#[test]
fn a_final_does_not_expire() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&fin(4), 0).unwrap();
    rig.complete_write(CLOSE_MS - 1);
    rig.pump(CLOSE_MS - 1);
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0), Seen::Final(4)]);
}

// A control message that has not started after `control_max_age` closes the transport.
#[test]
fn a_control_message_older_than_its_limit_closes_the_transport() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&declare_key(1), 0).unwrap();
    assert!(!rig.start_write(CONTROL_MAX_AGE_MS - 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(CONTROL_MAX_AGE_MS + 1));
    assert_eq!(rig.closed, Some(CloseReason::ControlAge));
}

// ---------------------------------------------------------------------------------------------
// Capacity
// ---------------------------------------------------------------------------------------------

// The budget of a priority is never exceeded; what does not fit is refused; other priorities
// and control messages are still admitted; everything is given back when it has been sent.
#[test]
fn the_budget_of_a_priority_is_a_hard_limit() {
    let conf = conf();
    let mut rig = Rig::new(conf.clone());
    let mut admitted = 0;
    loop {
        match rig.admit(&put(DATA, 900), 0) {
            Ok(()) => admitted += 1,
            Err(refusal) => {
                assert_eq!(refusal, Refusal::LinkBudget);
                break;
            }
        }
        let usage = rig.sender.usage();
        assert!(usage.data[DATA as usize] <= conf.data_bytes, "{usage:?}");
    }
    assert!(
        admitted >= 7 && admitted <= conf.data_bytes / 900,
        "{admitted}"
    );
    rig.admit(&put(Priority::RealTime, 900), 0).unwrap();
    rig.admit(&declare_key(1), 0).unwrap();
    rig.admit(&fin(1), 0).unwrap();
    let usage = rig.sender.usage();
    assert!(usage.reserve > 0 && usage.reserve <= conf.reserve_min_bytes);
    // The reserve in use is inside the minimum taken at activation.
    assert_eq!(
        rig.pool.in_use(),
        conf.reserve_min_bytes + usage.data.iter().sum::<usize>() + usage.large
    );
    rig.pump(0);
    assert_eq!(rig.rx.put_sizes().len(), admitted + 1);
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.pool.in_use(), conf.reserve_min_bytes);
}

// A message longer than the budget of its priority uses the budget for large messages; one
// that fits neither is refused; one larger than any budget is refused as too large.
#[test]
fn large_messages_have_their_own_budget() {
    let conf = conf();
    let rig = Rig::new(conf.clone());
    rig.admit(&put(DATA, 40 * 1024), 0).unwrap();
    let usage = rig.sender.usage();
    assert!(usage.large >= 40 * 1024 && usage.large <= conf.large_bytes);
    assert_eq!(usage.data[DATA as usize], 0);
    assert_eq!(
        rig.admit(&put(DATA, 60 * 1024), 0),
        Err(Refusal::LinkBudget)
    );
    assert_eq!(
        rig.admit(&put(DATA, conf.large_bytes + 1), 0),
        Err(Refusal::TooLarge)
    );
    assert_eq!(rig.sender.usage(), usage);
}

// A droppable message is admitted only while its priority holds less than today's queue of
// that priority; blocking messages are still admitted then.
#[test]
fn a_droppable_message_is_refused_where_todays_queue_is_full() {
    let conf = conf();
    let rig = Rig::new(conf.clone());
    let todays_queue = conf.queue_size[DATA as usize] * MTU as usize;
    let mut admitted = 0;
    while rig.admit(&put_droppable(DATA, 500), 0).is_ok() {
        admitted += 1;
    }
    assert!(
        admitted >= 1 && admitted * 500 <= todays_queue + 500,
        "{admitted}"
    );
    assert_eq!(
        rig.admit(&put_droppable(DATA, 500), 0),
        Err(Refusal::Droppable)
    );
    let mut best_effort = put(DATA, 500);
    best_effort.reliability = Reliability::BestEffort;
    assert_eq!(rig.admit(&best_effort, 0), Err(Refusal::Droppable));
    rig.admit(&put(DATA, 500), 0).unwrap();
}

// Control messages, finals and markers have a reserve of their own; when it cannot hold one
// more, the transport is closed instead of dropping it.
#[test]
fn the_reserve_overflowing_closes_the_transport() {
    let conf = conf();
    let mut rig = Rig::new(conf.clone());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    let mut admitted = 0;
    while rig.admit(&declare_key(admitted as ExprId + 1), 0).is_ok() {
        admitted += 1;
        assert!(rig.sender.usage().reserve <= conf.reserve_max_bytes);
        assert!(admitted < 10_000);
    }
    assert!(admitted >= 8, "{admitted}");
    assert!(!rig.start_write(1));
    assert_eq!(rig.closed, Some(CloseReason::ReserveOverflow));
    assert_eq!(rig.admit(&put(DATA, 10), 1), Err(Refusal::Closed));
}

// Each link takes its minimum reserve when it is activated; a link that cannot get it is not
// activated; the reserve comes back when the link's sender ends.
#[test]
fn the_minimum_reserve_is_taken_at_activation() {
    let conf = conf();
    let pool = ProcessPool::new(conf.reserve_min_bytes * 3 / 2);
    let mut first = Rig::in_pool(conf.clone(), pool.clone()).unwrap();
    assert_eq!(pool.in_use(), conf.reserve_min_bytes);
    assert_eq!(
        Rig::in_pool(conf.clone(), pool.clone()).err(),
        Some(ActivationError::ReserveUnavailable)
    );
    // A control message of the first link still fits: its minimum is its own.
    first.admit(&declare_key(1), 0).unwrap();
    first.task.take().unwrap().abort();
    assert_eq!(pool.in_use(), 0);
    assert!(Rig::in_pool(conf, pool).is_ok());
}

// Links that admit at the same time never hold more than the process pool together, and the
// refusals say that the process limit was the reason.
#[test]
fn concurrent_admissions_never_exceed_the_process_pool() {
    const LINKS: usize = 4;
    const THREADS_PER_LINK: usize = 2;
    let conf = conf();
    let total = LINKS * conf.reserve_min_bytes + 24 * 1024;
    let pool = ProcessPool::new(total);
    let rigs: Vec<Rig> = (0..LINKS)
        .map(|_| Rig::in_pool(conf.clone(), pool.clone()).unwrap())
        .collect();
    let senders: Vec<Arc<Sender>> = rigs.iter().map(|rig| rig.sender.clone()).collect();
    let now = Instant::now();
    let process_limited = AtomicUsize::new(0);
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                let in_use = pool.in_use();
                assert!(in_use <= total, "{in_use} > {total}");
            }
        });
        let producers: Vec<_> = senders
            .iter()
            .flat_map(|sender| (0..THREADS_PER_LINK).map(move |_| sender))
            .map(|sender| {
                let process_limited = &process_limited;
                s.spawn(move || {
                    for i in 0..2_000 {
                        let priority = if i % 2 == 0 { DATA } else { Priority::RealTime };
                        let msg = put(priority, 700);
                        if sender.admit(msg.as_ref(), None, now) == Err(Refusal::ProcessLimit) {
                            process_limited.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                })
            })
            .collect();
        for p in producers {
            p.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
    });
    assert!(process_limited.load(Ordering::Relaxed) > 0);
    let held: usize = rigs.iter().map(|rig| rig.used()).sum();
    assert!(held <= total - LINKS * conf.reserve_min_bytes, "{held}");
    assert_eq!(pool.in_use(), held + LINKS * conf.reserve_min_bytes);
}

// A forced close gives every reservation back and reports the queries that were not started.
#[test]
fn a_forced_close_gives_everything_back() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 5 * MTU as usize), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&query(3, None), 0).unwrap();
    rig.admit(&declare_key(1), 0).unwrap();
    rig.admit(&put(Priority::Background, 40 * 1024), 0).unwrap();
    rig.task.take().unwrap().abort();
    assert_eq!(rig.pool.in_use(), 0);
    assert_eq!(rig.undelivered(), [(3, UndeliveredReason::NotDelivered)]);
    assert_eq!(rig.admit(&put(DATA, 10), 1), Err(Refusal::Closed));
}

// A query refused at admission is reported, so that its branch ends at once.
#[test]
fn a_refused_query_is_reported() {
    let rig = Rig::new(conf());
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    // The priority is full to the last 900 bytes: fill the rest with small publications.
    while rig.admit(&put(DATA, 1), 0).is_ok() {}
    assert_eq!(rig.admit(&query(3, None), 0), Err(Refusal::LinkBudget));
    assert_eq!(rig.undelivered(), [(3, UndeliveredReason::NotDelivered)]);
}

// ---------------------------------------------------------------------------------------------
// What the budgets count
// ---------------------------------------------------------------------------------------------

/// Counts what a thread asks of the allocator and what it gives back.
mod heap {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    struct Counting;

    thread_local! {
        static ASKED: Cell<usize> = const { Cell::new(0) };
        static GIVEN_BACK: Cell<usize> = const { Cell::new(0) };
        /// The most that the thread held since the last [`Mark`] was made, as `ASKED` less
        /// `GIVEN_BACK` at that moment.
        static PEAK: Cell<isize> = const { Cell::new(isize::MIN) };
        /// The allocations that the thread gave back.
        static FREES: Cell<usize> = const { Cell::new(0) };
    }

    fn count(asked: usize, given_back: usize) {
        let _ = ASKED.try_with(|bytes| bytes.set(bytes.get() + asked));
        let _ = GIVEN_BACK.try_with(|bytes| bytes.set(bytes.get() + given_back));
        if asked > given_back {
            let _ = PEAK.try_with(|peak| {
                let asked = ASKED.try_with(Cell::get).unwrap_or(0) as isize;
                let given_back = GIVEN_BACK.try_with(Cell::get).unwrap_or(0) as isize;
                peak.set(peak.get().max(asked - given_back));
            });
        }
    }

    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let ptr = System.alloc(layout);
            if !ptr.is_null() {
                count(layout.size(), 0);
            }
            ptr
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let ptr = System.alloc_zeroed(layout);
            if !ptr.is_null() {
                count(layout.size(), 0);
            }
            ptr
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            System.dealloc(ptr, layout);
            count(0, layout.size());
            let _ = FREES.try_with(|frees| frees.set(frees.get() + 1));
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            let new = System.realloc(ptr, layout, new_size);
            if !new.is_null() {
                count(new_size, layout.size());
            }
            new
        }
    }

    #[global_allocator]
    static COUNTING: Counting = Counting;

    /// A moment of the calling thread, from which what it asks of the allocator is counted.
    pub(super) struct Mark {
        asked: usize,
        given_back: usize,
    }

    impl Mark {
        /// The peak of the thread is counted from the last mark that was made.
        pub(super) fn new() -> Self {
            let mark = Self {
                asked: ASKED.with(Cell::get),
                given_back: GIVEN_BACK.with(Cell::get),
            };
            PEAK.with(|peak| peak.set(mark.asked as isize - mark.given_back as isize));
            mark
        }

        /// The most that the thread has held more than it did, at any moment since: what it
        /// asked for and gave back in between is counted while it was held.
        pub(super) fn peak(&self) -> isize {
            PEAK.with(Cell::get) - (self.asked as isize - self.given_back as isize)
        }

        /// The allocations that the thread has given back so far.
        pub(super) fn frees() -> usize {
            FREES.with(Cell::get)
        }

        /// The bytes that the thread has asked for since.
        pub(super) fn asked(&self) -> usize {
            ASKED.with(Cell::get) - self.asked
        }

        /// The bytes that the thread holds more than it did.
        pub(super) fn held(&self) -> isize {
            self.asked() as isize - (GIVEN_BACK.with(Cell::get) - self.given_back) as isize
        }
    }
}

// The budgets count what the sender holds: the bytes that it has asked of the allocator for
// the messages it has taken are never more than what these messages are charged, when they
// are handed over and when the task has sorted them into its queues and tables. When
// everything has been sent, nothing is kept for it: not the messages, and not the room that
// queues and tables had for them. Each kind of message is measured on its own, so that what
// one kind is charged too much does not hide what another is charged too little.
#[test]
fn the_budgets_count_what_a_sender_holds() {
    holds_what_it_is_charged(
        "small publications",
        (0..20_000).map(|_| put(DATA, 1)).collect(),
    );
    holds_what_it_is_charged(
        "publications that use key expression ids",
        (1..=500)
            .map(|id| put_key(Priority::Background, 16, id))
            .collect(),
    );
    holds_what_it_is_charged(
        "undeclarations that wait for the uses of their ids",
        (1..=500)
            .map(|id| put_key(Priority::Background, 16, id))
            .chain((1..=500).map(undeclare_key))
            .collect(),
    );
    // Queries whose branch ends before the age limit, and others.
    holds_what_it_is_charged(
        "queries",
        (0..900)
            .map(|rid| query(rid, Some(Duration::from_millis(100))))
            .chain((0..900).map(|rid| query(1_000 + rid, None)))
            .collect(),
    );
    holds_what_it_is_charged(
        "replies and finals",
        (0..300)
            .map(|rid| reply_on(rid, 16, "robot/srv/some/key".into()))
            .chain((0..300).map(fin))
            .collect(),
    );
    // A query like these is the one whose head is the most when it is decoded.
    holds_what_it_is_charged(
        "queries with a full stack of timestamps",
        (0..200)
            .map(|rid| stacked_query(rid, Some(Duration::from_millis(100)), 255))
            .collect(),
    );
    holds_what_it_is_charged("declarations", (1..=2_000).map(declare_key).collect());
    holds_what_it_is_charged(
        "messages longer than a batch",
        (0..3).map(|_| put(DATA, 40 * 1024)).collect(),
    );
}

// Queries that are given up without being started leave nothing behind either: the table of
// the queries that have not started gives back its room however they end.
#[test]
fn queries_that_are_given_up_leave_nothing_behind() {
    let conf = HandoverConf {
        data_bytes: 16 << 20,
        large_bytes: 16 << 20,
        ..conf()
    };
    let max_age_ms = conf.max_age.as_millis() as u64;
    let mut rig = Rig::new(conf);
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    let mark = heap::Mark::new();
    for rid in 0..4_000 {
        rig.admit(&query(rid, None), 0).unwrap();
    }
    // The write stays pending and the queries pass their age: all are given up.
    assert!(!rig.start_write(max_age_ms + 1));
    assert_eq!(rig.closed, None);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 1);
    assert_eq!(rig.undelivered().len(), COMPLETION_CAPACITY);
    let held = mark.held();
    assert!(
        held <= SENDER_FIXED as isize,
        "{held} bytes held for queries that were given up"
    );
}

// A sender that ends gives its worker back between the steps of its end, and what it has given
// back to the budgets by then is another link's to take. So at each of these moments it holds
// no more than its remaining messages are charged: the place of a discarded message in the
// queue of its priority, among the queries whose branch ends early, among the uses of a key
// expression id and among the undeclarations that wait has gone before its charge. And a step
// gives a bounded number of allocations back: nothing that grew with the traffic is left to be
// destroyed at once, in the last step.
#[tokio::test]
async fn a_sender_that_ends_holds_no_more_than_it_is_charged() {
    let early = || -> Vec<NetworkMessage> {
        (0..12_000)
            .map(|rid| query(rid, Some(Duration::from_millis(100))))
            .collect()
    };
    ends_holding_what_it_is_charged("queries whose branch ends early", early(), true).await;
    ends_holding_what_it_is_charged("the same, not yet sorted", early(), false).await;
    ends_holding_what_it_is_charged(
        "undeclarations that wait for the uses of their ids",
        (1..=20_000)
            .map(|id| put_key(Priority::Background, 16, id))
            .chain((1..=20_000).map(undeclare_key))
            .collect(),
        true,
    )
    .await;
    ends_holding_what_it_is_charged(
        "small publications",
        (0..20_000).map(|_| put(DATA, 1)).collect(),
        true,
    )
    .await;
    ends_holding_what_it_is_charged(
        "replies and finals",
        (0..4_000)
            .map(|rid| reply_on(rid, 16, "robot/srv/some/key".into()))
            .chain((0..4_000).map(fin))
            .collect(),
        true,
    )
    .await;
}

/// Hands `msgs` over to a sender whose link is writing, lets the task sort them (`sorted`) or
/// not, and ends the sender in steps. After each step, what the thread has asked of the
/// allocator since the messages were handed over and not given back is compared with what the
/// budgets still count, and the allocations that the step gave back are counted.
async fn ends_holding_what_it_is_charged(kind: &str, msgs: Vec<NetworkMessage>, sorted: bool) {
    use std::future::Future;

    /// A discarded message gives back its bytes, its entry, what it keeps as a query, its node
    /// in what was handed over and, now and then, a node of a table: fewer than this.
    const FREES_PER_ENTRY: usize = 8;

    let mut rig = Rig::new(HandoverConf {
        data_bytes: 32 << 20,
        large_bytes: 32 << 20,
        reserve_min_bytes: 64 * 1024,
        reserve_max_bytes: 32 << 20,
        ..conf()
    });
    // A write is pending: what is handed over stays with the sender.
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));

    let used = rig.used() as isize;
    let mark = heap::Mark::new();
    for msg in &msgs {
        rig.admit(msg, 0).unwrap();
    }
    if sorted {
        assert!(!rig.start_write(0));
        assert_eq!(rig.closed, None, "{kind}");
        assert_eq!(rig.task.as_ref().unwrap().nodes(), msgs.len() + 1, "{kind}");
    }

    let mut abort = std::pin::pin!(rig.task.take().unwrap().abort_in_steps());
    let mut steps = 0;
    loop {
        let frees = heap::Mark::frees();
        let poll = std::future::poll_fn(|cx| std::task::Poll::Ready(abort.as_mut().poll(cx))).await;
        steps += 1;
        let status = rig.sender.status();
        let (held, charged) = (mark.held(), rig.used() as isize - used);
        assert!(
            held <= charged + SENDER_FIXED as isize,
            "{kind}, step {steps} of the end ({} discarded): {held} bytes held, {charged} \
             charged",
            status.discarded_at_close
        );
        let freed = heap::Mark::frees() - frees;
        assert!(
            freed <= FREES_PER_ENTRY * task::QUANTUM + 64,
            "{kind}, step {steps} of the end ({} discarded): {freed} allocations given back \
             in one step",
            status.discarded_at_close
        );
        if poll.is_ready() {
            break;
        }
    }
    assert!(steps > msgs.len() / task::QUANTUM, "{kind}: {steps} steps");
    assert_eq!(rig.pool.in_use(), 0, "{kind}");
    assert_eq!(rig.sender.status().discarded_at_close, msgs.len(), "{kind}");
    let held = mark.held();
    assert!(
        held <= SENDER_FIXED as isize,
        "{kind}, ended: {held} bytes held"
    );
}

// The tables that grow with the traffic are charged for each entry what a table keeps for it
// when the table is at its emptiest. That is when most of its entries have left it from all
// over the table, not from one end: of 12,000 queries, five of every six are given up at the
// end of their branch while the link is writing. What is left, in tables that have lost most
// of their entries and a queue that has been moved to a smaller room, is held within its
// charge, at every step on the way.
#[test]
fn what_is_left_in_tables_that_have_emptied_is_held_within_its_charge() {
    const QUERIES: u32 = 12_000;
    /// The first node of each table is not a message's: it is part of what a sender holds
    /// whatever the traffic.
    const FIRST_NODES: isize = 2 * 1024;
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 32 << 20,
        ..conf()
    });
    // A write is pending: what is handed over stays with the sender.
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));

    let used = rig.used() as isize;
    let mark = heap::Mark::new();
    let stays = |rid: u32| rid % 6 == 0;
    for rid in 0..QUERIES {
        let branch_end_ms = if stays(rid) { 9_000 } else { 50 };
        rig.admit_until(&query(rid, None), 0, branch_end_ms)
            .unwrap();
    }
    assert!(!rig.start_write(0));
    assert_eq!(rig.task.as_ref().unwrap().nodes(), QUERIES as usize + 1);

    let leaving = (0..QUERIES).filter(|rid| !stays(*rid)).count();
    let now = rig.at(60);
    let (mut given_up, mut steps) = (0, 0);
    while given_up < leaving {
        match rig.task.as_mut().unwrap().step(now) {
            Step::Idle(_) | Step::Again => {}
            _ => panic!("the link is writing, and nothing closes the sender"),
        }
        let reported = rig.undelivered();
        assert!(reported.iter().all(|(rid, _)| !stays(*rid)));
        given_up += reported.len();
        steps += 1;
        assert!(steps <= 2 * leaving, "the queries are not given up");
        let (held, charged) = (mark.held(), rig.used() as isize - used);
        assert!(
            held <= charged + FIRST_NODES,
            "{given_up} queries given up: {held} bytes held, {charged} charged"
        );
    }
    assert_eq!(rig.closed, None);
    assert_eq!(rig.sender.status().expired, leaving);
    assert_eq!(
        rig.task.as_ref().unwrap().nodes(),
        QUERIES as usize - leaving + 1
    );
}

/// A query that carries `records` timestamps of the nodes that it passed.
fn stacked_query(rid: RequestId, timeout: Option<Duration>, records: usize) -> NetworkMessage {
    use zenoh_protocol::network::timestamp_stack::{Interception, TimestampStack};

    let mut msg = query(rid, timeout);
    if let NetworkBody::Request(request) = &mut msg.body {
        request.ext_ts_stack = Some(request::ext::TsStackType {
            ts_stack: TimestampStack {
                conf_flags: 1,
                stack: (0..records)
                    .map(|_| Interception {
                        flags: 1,
                        timestamp: vec![],
                    })
                    .collect(),
            },
        });
    }
    msg
}

// A query that is started later than it came is sent with the time that it has left: the
// timeout is written into its head. Nothing is asked of the allocator for that. And the most
// that the thread holds for the query at any moment, from before the query is handed over
// until its head has been written, is within what the query is charged: what is asked for and
// given back in between counts while it is held. The worst query for a rewrite that decodes
// the head is one with a full stack of timestamps: 255 records of two bytes each on the wire
// are 255 vectors when they are decoded.
#[test]
fn a_query_that_is_written_again_asks_nothing_of_the_allocator() {
    let default = conf().default_query_timeout;
    for (came_with, left) in [
        (Some(Duration::from_secs(1)), Duration::from_millis(990)),
        (None, default - Duration::from_millis(10)),
    ] {
        for records in [0, 3, 255] {
            let rig = Rig::new(HandoverConf {
                data_bytes: 1 << 20,
                ..conf()
            });
            let at = rig.at(0);
            // The tables of the sender have their first node: that is not this query's.
            let first = rig
                .sender
                .prepare(query(1, None).as_ref(), None, at)
                .unwrap();
            let used = rig.used() as isize;

            let msg = stacked_query(42, came_with, records);
            let what = format!("a query with {records} timestamps that came with {came_with:?}");
            let admission = heap::Mark::new();
            let mut prepared = rig.sender.prepare(msg.as_ref(), None, at).unwrap();
            let charged = rig.used() as isize - used;
            let Some(Item::Entry(entry)) = prepared.item.front_mut() else {
                panic!("a query is an entry");
            };
            let asked = admission.asked();
            task::forward_remaining_lifetime(entry, at + Duration::from_millis(10), default);
            assert_eq!(
                admission.asked() - asked,
                0,
                "{what}: bytes asked of the allocator to write its timeout"
            );
            let peak = admission.peak();
            assert!(
                peak <= charged,
                "{what}: {peak} bytes held at one moment, {charged} charged"
            );

            // It is the same query, with the time that it has left.
            let mut expected = msg.clone();
            if let NetworkBody::Request(request) = &mut expected.body {
                request.ext_timeout = Some(left);
            }
            let mut bytes = Vec::new();
            Zenoh080::new()
                .write(&mut (&mut bytes).writer(), expected.as_ref())
                .unwrap();
            assert_eq!(&entry.bytes[entry.skip..], bytes, "{what}");
            drop(prepared);
            drop(first);
            assert_eq!(rig.used(), 0);
        }
    }
}

/// Hands `msgs` over to a sender whose link is writing, lets the task sort them, and then
/// lets everything be sent. What the thread has asked of the allocator since the first of
/// these moments and not given back is compared with what the budgets count: the most that it
/// held at any moment on the way to each of them, not only what it holds when it is there. What
/// is asked for and given back between two moments (room to write something again, a table
/// that is moved) is held while it exists, and counts.
fn holds_what_it_is_charged(kind: &str, msgs: Vec<NetworkMessage>) {
    /// What the sender may ask for while it sends, whatever it sends: the list of the entries
    /// of a batch, a message longer than a batch as it is cut into fragments.
    const WHILE_SENDING: isize = 2 * 1024;

    let mut rig = Rig::new(HandoverConf {
        data_bytes: 16 << 20,
        large_bytes: 16 << 20,
        reserve_min_bytes: 64 * 1024,
        reserve_max_bytes: 16 << 20,
        ..conf()
    });
    // A write is pending: what is handed over stays with the sender.
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));

    let used = rig.used();
    let mark = heap::Mark::new();
    for msg in &msgs {
        rig.admit(msg, 0).unwrap();
    }
    // Nothing is given back while messages are handed over: the charge only grows, and the
    // most that was held is compared with it.
    let charged = (rig.used() - used) as isize;
    let held = mark.peak();
    assert!(
        held <= charged,
        "{kind}, handed over: {held} bytes held, {charged} charged"
    );

    // The task takes them and sorts them.
    let now = rig.at(0);
    loop {
        match rig.task.as_mut().unwrap().step(now) {
            Step::Again => {}
            Step::Idle(_) => break,
            _ => panic!("{kind}: a batch during a write, or the sender closed"),
        }
    }
    assert_eq!(rig.task.as_ref().unwrap().nodes(), msgs.len() + 1);
    let charged = (rig.used() - used) as isize;
    let held = mark.peak();
    assert!(
        held <= charged + SENDER_FIXED as isize,
        "{kind}, in the queues: {held} bytes held, {charged} charged"
    );

    // Everything is sent. On the way the sender holds less and less: it asks for nothing
    // that grows with a message, such as room to write the head of a query again.
    let sending = heap::Mark::new();
    rig.complete_write(1);
    let now = rig.at(1);
    loop {
        let task = rig.task.as_mut().unwrap();
        match task.step(now) {
            Step::Write(batch) => task.written(batch, now),
            Step::Again => {}
            Step::Idle(_) => break,
            _ => panic!("{kind}: the sender closed"),
        }
    }
    let above = sending.peak();
    assert!(
        above <= WHILE_SENDING,
        "{kind}, while it is sent: {above} bytes held above what was held before"
    );
    // Nothing of it is charged any more, and nothing is kept for it.
    assert_eq!(rig.used(), 0, "{kind}");
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 0, "{kind}");
    assert!(rig.undelivered().is_empty(), "{kind}");
    let held = mark.held();
    assert!(
        held <= SENDER_FIXED as isize,
        "{kind}, everything sent: {held} bytes held"
    );
}

// What a message is charged besides its bytes stays a few hundred bytes: the budgets of a
// rule are sized in messages with these numbers.
const _: () = {
    assert!(ENTRY_CHARGE >= 128 && ENTRY_CHARGE <= 384);
    assert!(KEY_CHARGE <= 128 && PARK_CHARGE <= 256 && REQUEST_CHARGE <= 512);
    assert!(LOSS_CHARGE <= 192);
};

// The numbers that the description of the budgets gives for a 64-bit target: an entry 288, a
// use of a key expression id 28 more, an undeclaration 108 more, a query 224 more and the
// room for its timeout, the record of a refused reply 99. A change of a kept type that moves
// one of them is a change of how many messages a budget holds, and is to be said there.
#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
const _: () = {
    assert!(ENTRY_CHARGE == 288 && KEY_CHARGE == 28 && PARK_CHARGE == 108);
    assert!(REQUEST_CHARGE == 224 && HEAD_ROOM == 12 && LOSS_CHARGE == 99);
};

// A message that is refused for its budget asks nothing of the allocator: the room is taken
// before anything is made for the message.
#[test]
fn a_refusal_asks_nothing_of_the_allocator() {
    let rig = Rig::new(conf());
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    while rig.admit(&put(DATA, 1), 0).is_ok() {}
    let publication = put(DATA, 900);
    let question = query(3, Some(Duration::from_secs(1)));
    // The report of an unsent query has its place among the reports from here on.
    assert_eq!(rig.admit(&question, 0), Err(Refusal::LinkBudget));
    let mark = heap::Mark::new();
    assert_eq!(rig.admit(&publication, 0), Err(Refusal::LinkBudget));
    assert_eq!(rig.admit(&question, 0), Err(Refusal::LinkBudget));
    assert_eq!(mark.asked(), 0, "a refusal asked for memory");

    // A refused reply is recorded with its key, in the reserve. When the reserve has no room
    // for the record, nothing is made for it either: the transport is closed.
    let conf = conf();
    let key = "k".repeat(600);
    let finals = (0..100).map(fin).collect::<Vec<_>>();
    let answer = reply_on(7, 16, key.into());
    for last in &finals {
        if rig.sender.usage().reserve + 600 > conf.reserve_max_bytes {
            break;
        }
        rig.admit(last, 0).unwrap();
    }
    assert!(rig.sender.usage().reserve + 600 > conf.reserve_max_bytes);
    let mark = heap::Mark::new();
    assert_eq!(rig.admit(&answer, 0), Err(Refusal::LinkBudget));
    assert_eq!(mark.asked(), 0, "a record without room asked for memory");
    assert_eq!(rig.admit(&publication, 0), Err(Refusal::Closed));
}

// A control message that a producer has prepared when the sender ends holds its part of the
// reserve until the producer gives it back: the minimum of the link goes back to the process
// without that part, so that no other link is given bytes that are still in use.
#[test]
fn a_prepared_control_message_keeps_its_reserve_when_the_sender_ends() {
    let conf = conf();
    // The process has room for the minimum reserve of one link.
    let pool = ProcessPool::new(conf.reserve_min_bytes);
    let mut rig = Rig::in_pool(conf.clone(), pool.clone()).unwrap();
    let at = rig.at(0);
    let prepared = rig
        .sender
        .prepare(declare_key(1).as_ref(), None, at)
        .unwrap();
    let held = rig.sender.usage().reserve;
    assert!(held > 0);
    assert_eq!(pool.in_use(), conf.reserve_min_bytes);

    rig.task.take().unwrap().abort();
    assert_eq!(pool.in_use(), held, "the reserve of a message that exists");
    assert_eq!(
        Rig::in_pool(conf.clone(), pool.clone()).err(),
        Some(ActivationError::ReserveUnavailable)
    );

    assert_eq!(rig.sender.commit(prepared).err(), Some(Refusal::Closed));
    assert_eq!(pool.in_use(), 0);
    assert_eq!(rig.sender.usage(), Usage::default());
    assert!(Rig::in_pool(conf, pool).is_ok());
}

// ---------------------------------------------------------------------------------------------
// Life cycle
// ---------------------------------------------------------------------------------------------

// A link whose write does not complete for `wait_before_close` is closed, although everything
// that waited behind the write has expired meanwhile. The decision is final.
#[test]
fn a_link_without_progress_is_closed_once() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put(DATA, 10), 0).unwrap();
    assert!(!rig.start_write(CLOSE_MS - 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(CLOSE_MS + 1));
    assert_eq!(rig.closed, Some(CloseReason::NoProgress));
    // The write completing afterwards changes nothing.
    rig.closed = None;
    rig.complete_write(CLOSE_MS + 2);
    assert!(!rig.start_write(CLOSE_MS + 3));
    assert_eq!(rig.closed, Some(CloseReason::NoProgress));
    assert_eq!(
        rig.admit(&put(DATA, 10), CLOSE_MS + 3),
        Err(Refusal::Closed)
    );
}

// A slow link whose writes complete inside the period is not closed.
#[test]
fn progress_inside_the_period_keeps_the_link() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(Priority::Background, 8 * MTU as usize), 0)
        .unwrap();
    let mut ms = 0;
    while rig.start_write(ms) {
        ms += CLOSE_MS - 1;
        assert!(!rig.start_write(ms));
        rig.complete_write(ms);
    }
    assert_eq!(rig.closed, None);
    assert_eq!(rig.rx.put_sizes(), [8 * MTU as usize]);
}

// An idle sender asks for no wake-up, and time passing does not close it.
#[test]
fn an_idle_link_has_no_deadline() {
    let mut rig = Rig::new(conf());
    let now = rig.at(0);
    assert!(matches!(
        rig.task.as_mut().unwrap().step(now),
        Step::Idle(None)
    ));
    rig.admit(&put(DATA, 10), 0).unwrap();
    rig.pump(0);
    let later = rig.at(10 * CLOSE_MS);
    assert!(matches!(
        rig.task.as_mut().unwrap().step(later),
        Step::Idle(None)
    ));
}

// While something waits behind a pending write, the sender asks to be woken at the earliest
// of its deadlines.
#[test]
fn a_waiting_sender_asks_for_its_earliest_deadline() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put(DATA, 10), 10).unwrap();
    let now = rig.at(20);
    let expiry = rig.at(10 + MAX_AGE_MS);
    match rig.task.as_mut().unwrap().step(now) {
        Step::Idle(Some(deadline)) => assert_eq!(deadline, expiry),
        _ => panic!("the sender should wait for the age of the queued publication"),
    }
    let now = rig.at(10 + MAX_AGE_MS + 1);
    let close = rig.at(CLOSE_MS);
    match rig.task.as_mut().unwrap().step(now) {
        Step::Idle(Some(deadline)) => assert_eq!(deadline, close),
        _ => panic!("the sender should wait for the close period of the pending write"),
    }
}

// An orderly close sends what was admitted before it and admits nothing more.
#[test]
fn an_orderly_close_sends_what_was_admitted() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 3 * MTU as usize), 0).unwrap();
    rig.admit(&put(Priority::Background, 10), 0).unwrap();
    rig.admit(&fin(2), 0).unwrap();
    rig.sender.seal();
    assert_eq!(rig.admit(&put(DATA, 10), 0), Err(Refusal::Closed));
    rig.pump(0);
    assert!(rig.flushed);
    assert_eq!(rig.rx.put_sizes(), [3 * MTU as usize, 10]);
    assert!(rig.seen().contains(&Seen::Final(2)));
    assert_eq!(rig.used(), 0);
}

// Whoever ends the pending queries of the face of this transport stops its queries first. The
// call returns every query that was handed over and has not started, whether the task has
// taken it or not, and none of them is sent afterwards; a query that had started is not
// returned; everything else goes on.
#[test]
fn stopping_the_queries_returns_those_that_have_not_started() {
    let mut rig = Rig::new(conf());
    // The first query is in the batch that the link is writing.
    rig.admit_until(&query(1, None), 0, 1_000).unwrap();
    assert!(rig.start_write(0));
    // The second is in its queue, the third is handed over and not yet taken.
    rig.admit_until(&query(2, None), 0, 1_000).unwrap();
    assert!(!rig.start_write(0));
    rig.admit_until(&query(3, None), 0, 1_000).unwrap();
    rig.admit(&put(DATA, 10), 0).unwrap();

    let mut stopped: Vec<_> = rig
        .sender
        .stop_requests()
        .into_iter()
        .map(|u| (u.rid, u.reason))
        .collect();
    stopped.sort_by_key(|(rid, _)| *rid);
    assert_eq!(
        stopped,
        [
            (2, UndeliveredReason::NotDelivered),
            (3, UndeliveredReason::NotDelivered)
        ]
    );
    // No query is taken any more: its branch ends with the face.
    assert_eq!(
        rig.admit_until(&query(4, None), 0, 1_000),
        Err(Refusal::Closed)
    );
    assert!(rig.sender.stop_requests().is_empty());

    rig.complete_write(1);
    rig.pump(1);
    assert_eq!(rig.seen(), [Seen::Request(1), Seen::Put(DATA, 10, 0)]);
    // They are not reported a second time.
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.sender.status().queries_undelivered, 2);
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 0);
}

// The reports that waited to be taken are returned with the queries that are stopped, and a
// query that the task gives up afterwards is not among the stopped ones twice.
#[test]
fn stopping_the_queries_returns_the_reports_that_waited() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    // Expired in its queue, and reported: the report waits.
    rig.admit(&query(5, Some(Duration::from_millis(50))), 0)
        .unwrap();
    assert!(!rig.start_write(50));
    // Queued.
    rig.admit(&query(6, None), 50).unwrap();
    assert!(!rig.start_write(50));
    let stopped: Vec<_> = rig
        .sender
        .stop_requests()
        .into_iter()
        .map(|u| (u.rid, u.reason))
        .collect();
    assert_eq!(
        stopped,
        [
            (5, UndeliveredReason::Expired),
            (6, UndeliveredReason::NotDelivered)
        ]
    );
    // The sender ends: the stopped query is discarded without another report.
    rig.task.take().unwrap().abort();
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.pool.in_use(), 0);
}

// A report that is being given to the handler of the transport when the queries are stopped
// has been handled when the stop returns: whoever closes the face afterwards does not end a
// query whose report is on its way.
#[test]
fn stopping_the_queries_waits_for_a_report_that_is_being_handled() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    };

    let rig = Rig::new(conf());
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    while rig.admit(&put(DATA, 1), 0).is_ok() {}
    // A refused query: its report waits.
    assert_eq!(rig.admit(&query(3, None), 0), Err(Refusal::LinkBudget));
    let (enter, entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let handled = AtomicBool::new(false);
    let (delivering, stopping) = (rig.sender.clone(), rig.sender.clone());
    std::thread::scope(|scope| {
        let handled = &handled;
        scope.spawn(move || {
            delivering.deliver_undelivered(|reports| {
                assert_eq!(reports.len(), 1);
                enter.send(()).unwrap();
                released.recv().unwrap();
                handled.store(true, Ordering::SeqCst);
            })
        });
        entered.recv().unwrap();
        let stop = scope.spawn(move || {
            let stopped = stopping.stop_requests();
            (stopped.len(), handled.load(Ordering::SeqCst))
        });
        std::thread::sleep(Duration::from_millis(100));
        let waited = !stop.is_finished();
        release.send(()).unwrap();
        let stopped = stop.join().unwrap();
        assert!(waited, "the stop did not wait for the handler");
        assert_eq!(stopped, (0, true));
    });
}

// ---------------------------------------------------------------------------------------------
// Conditions of the second design review
// ---------------------------------------------------------------------------------------------

// C2. A query is not started at or after the end of its routing branch, also when that end
// falls between its admission and the batch that would carry it.
#[test]
fn a_query_is_not_started_at_its_branch_expiry() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit_until(&query(9, None), 0, 100).unwrap();
    rig.admit_until(&query(10, None), 0, 101).unwrap();
    rig.complete_write(100);
    rig.pump(100);
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0), Seen::Request(10)]);
    assert_eq!(rig.undelivered(), [(9, UndeliveredReason::Expired)]);
}

// C2. A query forwards what is left of its routing branch when it is started. The time that
// passed before the sender got the query (an interceptor, the destinations served before this
// one) counts like the time it waited here: the branch has one end.
#[test]
fn a_query_forwards_what_is_left_of_its_branch() {
    let timeout_of = |rig: &Rig, rid: RequestId| {
        rig.rx
            .delivered
            .iter()
            .find_map(|(_, m)| match &m.body {
                NetworkBody::Request(r) if r.id == rid => Some(r.ext_timeout),
                _ => None,
            })
            .unwrap()
    };
    let second = Duration::from_millis(1_000);
    let mut rig = Rig::new(conf());
    // Sent in the millisecond in which its branch was made: as it came, with its timeout or
    // without one.
    rig.admit_until(&query(1, Some(second)), 0, 1_000).unwrap();
    rig.admit_until(&query(2, None), 0, 10_000).unwrap();
    rig.pump(0);
    assert_eq!(timeout_of(&rig, 1), Some(second));
    assert_eq!(timeout_of(&rig, 2), None);
    // A branch made at 0 with one second to live. Routing hands the query over 800 ms later,
    // and it waits 100 ms behind a write: 100 ms are left.
    rig.admit(&put(DATA, 900), 800).unwrap();
    assert!(rig.start_write(800));
    rig.admit_until(&query(3, Some(second)), 800, 1_000)
        .unwrap();
    // A query without a timeout has the default one of this node (ten seconds here) from the
    // moment its branch was made: it carries what is left of that.
    rig.admit_until(&query(4, None), 800, 10_000).unwrap();
    rig.complete_write(900);
    rig.pump(900);
    assert_eq!(timeout_of(&rig, 3), Some(Duration::from_millis(100)));
    assert_eq!(timeout_of(&rig, 4), Some(Duration::from_millis(9_100)));
    assert!(rig.rx.errors.is_empty(), "{:?}", rig.rx.errors);
    assert_eq!(rig.used(), 0);
}

// C2. The timeout a query carries: what is left of its branch in whole milliseconds, rounded
// up; never longer than it came with; none, for a query that came without one, while less
// than a millisecond of the default lifetime is used up.
#[test]
fn the_forwarded_timeout_is_what_is_left_rounded_up() {
    let (ms, us) = (Duration::from_millis, Duration::from_micros);
    let default = ms(10_000);
    let t0 = Instant::now();
    let left = |came_with, end: Duration, now: Duration| {
        task::remaining_lifetime(came_with, t0 + end, t0 + now, default)
    };
    assert_eq!(left(Some(ms(1_000)), ms(1_000), ms(0)), Some(ms(1_000)));
    assert_eq!(left(Some(ms(1_000)), ms(1_000), us(999)), Some(ms(1_000)));
    assert_eq!(left(Some(ms(1_000)), ms(1_000), us(1_000)), Some(ms(999)));
    assert_eq!(left(Some(ms(1_000)), ms(1_000), us(1_001)), Some(ms(999)));
    assert_eq!(left(Some(ms(1_000)), ms(1_000), us(999_500)), Some(ms(1)));
    assert_eq!(left(Some(ms(1_000)), ms(5_000), ms(0)), Some(ms(1_000)));
    assert_eq!(left(None, default, ms(0)), None);
    assert_eq!(left(None, default, us(999)), None);
    assert_eq!(left(None, default, us(1_000)), Some(ms(9_999)));
    assert_eq!(left(None, default, ms(9_990)), Some(ms(10)));
}

// C2. Whatever the query, what is sent after a wait is the query itself with the timeout that
// its branch has left. The branch was made at 0, the sender got the query at 20 and started it
// at 50.
#[test]
fn a_delayed_query_is_the_same_query_with_less_time() {
    for i in 0..300_u32 {
        let mut request = Request::rand();
        request.id = i;
        request.ext_qos = ext::QoSType::new(DATA, CongestionControl::Block, false);
        request.ext_timeout = (i % 3 != 0).then(|| Duration::from_millis(10_000 + i as u64));
        // The end of the branch: its timeout, or the default one of the node (`conf()`).
        let lifetime_ms = request.ext_timeout.map_or(10_000, |t| t.as_millis() as u64);
        let mut expected = request.clone();
        expected.ext_timeout = Some(Duration::from_millis(lifetime_ms - 50));
        let mut rig = Rig::new(HandoverConf {
            data_bytes: 1 << 20,
            ..conf()
        });
        rig.admit(&put(DATA, 900), 0).unwrap();
        assert!(rig.start_write(0));
        let msg = NetworkMessage::from(NetworkBody::Request(request));
        rig.admit_until(&msg, 20, lifetime_ms).unwrap();
        rig.complete_write(50);
        rig.pump(50);
        assert!(rig.rx.errors.is_empty(), "{:?}", rig.rx.errors);
        let (_, delivered) = rig.rx.delivered.last().unwrap();
        assert_eq!(delivered.body, NetworkBody::Request(expected), "query {i}");
        assert_eq!(rig.used(), 0);
    }
}

// C2. The head of a query that is written again for another timeout is, byte for byte, what
// the codec writes for the query with that timeout: with a timeout that is shorter, with one
// where there was none, and for a query that is sent as it came.
#[test]
fn a_head_written_again_is_what_the_codec_writes() {
    let default = conf().default_query_timeout;
    for i in 0..300_u32 {
        let mut request = Request::rand();
        request.id = i;
        request.ext_qos = ext::QoSType::new(DATA, CongestionControl::Block, false);
        request.ext_timeout = (i % 3 != 0).then(|| Duration::from_millis(10_000 + i as u64));
        let lifetime_ms = request.ext_timeout.map_or(10_000, |t| t.as_millis() as u64);
        // Started at once, a little later, and when almost nothing is left.
        for waited_ms in [0, 1 + (i as u64 * 37) % 9_000, lifetime_ms - 1] {
            let rig = Rig::new(HandoverConf {
                data_bytes: 1 << 20,
                ..conf()
            });
            let msg = NetworkMessage::from(NetworkBody::Request(request.clone()));
            let lifetime = RequestLifetime {
                expiry: rig.at(lifetime_ms),
                branch: None,
            };
            let mut prepared = rig
                .sender
                .prepare(msg.as_ref(), Some(&lifetime), rig.at(0))
                .unwrap();
            let Some(Item::Entry(entry)) = prepared.item.front_mut() else {
                panic!("a query is an entry");
            };
            task::forward_remaining_lifetime(entry, rig.at(waited_ms), default);

            let mut expected = request.clone();
            if waited_ms > 0 {
                expected.ext_timeout = Some(Duration::from_millis(lifetime_ms - waited_ms));
            }
            let expected = NetworkMessage::from(NetworkBody::Request(expected));
            let mut bytes = Vec::new();
            Zenoh080::new()
                .write(&mut (&mut bytes).writer(), expected.as_ref())
                .unwrap();
            assert_eq!(
                &entry.bytes[entry.skip..],
                bytes,
                "query {i} after {waited_ms} ms"
            );
            drop(prepared);
            assert_eq!(rig.used(), 0);
        }
    }
}

// C2. The timeout stands at its place among the extensions of a query, whichever of them the
// query has: it is the first one of a query that has no other (the header then says that an
// extension follows), the last one, or one between two others. Every set of the other
// extensions, with a timeout that keeps its length on the wire, one that gets shorter, and one
// where there was none.
#[test]
fn a_timeout_is_written_at_its_place_among_any_extensions() {
    use zenoh_protocol::network::timestamp_stack::{Interception, TimestampStack};

    let default = conf().default_query_timeout;
    for set in 0..64_u32 {
        let has = |bit: u32| set & (1 << bit) != 0;
        let request = Request {
            id: set,
            wire_expr: "q".into(),
            ext_qos: if has(0) {
                ext::QoSType::new(DATA, CongestionControl::Block, false)
            } else {
                ext::QoSType::DEFAULT
            },
            ext_tstamp: has(1).then(request::ext::TimestampType::rand),
            ext_nodeid: if has(2) {
                request::ext::NodeIdType { node_id: 7 }
            } else {
                request::ext::NodeIdType::DEFAULT
            },
            ext_target: if has(3) {
                request::ext::QueryTarget::All
            } else {
                Default::default()
            },
            ext_budget: has(4).then(|| 3.try_into().unwrap()),
            ext_timeout: None,
            ext_ts_stack: has(5).then(|| request::ext::TsStackType {
                ts_stack: TimestampStack {
                    conf_flags: 1,
                    stack: vec![
                        Interception {
                            flags: 1,
                            timestamp: vec![],
                        };
                        2
                    ],
                },
            }),
            payload: RequestBody::Query(Query::default()),
        };
        for came_with_ms in [None, Some(100), Some(200), Some(16_500)] {
            let lifetime_ms = came_with_ms.unwrap_or(default.as_millis() as u64);
            for waited_ms in [1, 50, lifetime_ms - 1] {
                let mut request = request.clone();
                request.ext_timeout = came_with_ms.map(Duration::from_millis);
                let rig = Rig::new(HandoverConf {
                    data_bytes: 1 << 20,
                    ..conf()
                });
                let msg = NetworkMessage::from(NetworkBody::Request(request.clone()));
                let lifetime = RequestLifetime {
                    expiry: rig.at(lifetime_ms),
                    branch: None,
                };
                let mut prepared = rig
                    .sender
                    .prepare(msg.as_ref(), Some(&lifetime), rig.at(0))
                    .unwrap();
                let Some(Item::Entry(entry)) = prepared.item.front_mut() else {
                    panic!("a query is an entry");
                };
                task::forward_remaining_lifetime(entry, rig.at(waited_ms), default);

                request.ext_timeout = Some(Duration::from_millis(lifetime_ms - waited_ms));
                let expected = NetworkMessage::from(NetworkBody::Request(request));
                let mut bytes = Vec::new();
                Zenoh080::new()
                    .write(&mut (&mut bytes).writer(), expected.as_ref())
                    .unwrap();
                assert_eq!(
                    &entry.bytes[entry.skip..],
                    bytes,
                    "extensions {set:06b}, came with {came_with_ms:?} ms, after {waited_ms} ms"
                );
            }
        }
    }
}

// C2. A query whose branch ends before the age limit is given up at that end, by a timer of
// the sender, wherever it stands in its queue: the sender does not wait for the query to reach
// the front, nor for the age limit.
#[test]
fn a_query_is_given_up_at_the_end_of_its_branch() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    // In front of the query, in the same queue, a publication that is not old.
    rig.admit(&put(DATA, 10), 0).unwrap();
    rig.admit(&query(9, Some(Duration::from_millis(50))), 0)
        .unwrap();
    let now = rig.at(20);
    let end = rig.at(50);
    match rig.task.as_mut().unwrap().step(now) {
        Step::Idle(Some(deadline)) => assert_eq!(deadline, end),
        _ => panic!("the sender should wait for the end of the branch of the query"),
    }
    assert!(rig.undelivered().is_empty());
    assert!(!rig.start_write(50));
    assert_eq!(rig.undelivered(), [(9, UndeliveredReason::Expired)]);
    // The batch in flight and the publication are what is left.
    assert_eq!(rig.sender.usage().entries, 2);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 2);
    rig.complete_write(60);
    rig.pump(60);
    assert_eq!(
        rig.seen(),
        [Seen::Put(DATA, 900, 0), Seen::Put(DATA, 10, 0)]
    );
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.used(), 0);
}

// C2. A query every branch of which has ended is not started: the one who asked has its final
// already, whatever ended the branches.
#[test]
fn a_query_that_is_over_is_not_started() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    let pending: Arc<dyn Any + Send + Sync> = Arc::new(());
    let over: Arc<dyn Any + Send + Sync> = Arc::new(());
    for (rid, query_of) in [(1, &pending), (2, &over)] {
        let lifetime = RequestLifetime {
            expiry: rig.at(1_000),
            branch: Some(Arc::downgrade(query_of)),
        };
        rig.sender
            .admit(query(rid, None).as_ref(), Some(&lifetime), rig.at(0))
            .unwrap();
    }
    drop(over);
    rig.complete_write(10);
    rig.pump(10);
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0), Seen::Request(1)]);
    assert_eq!(rig.undelivered(), [(2, UndeliveredReason::Expired)]);
    assert_eq!(rig.used(), 0);
}

// A query that is given up when a batch is built can be the last use of a key expression id.
// The undeclaration that waited for it is written in the same turn: the sender does not wait
// for the next message with it, and does not count it as a link without progress.
#[test]
fn an_undeclaration_freed_while_a_batch_is_built_is_written_at_once() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    // A query that uses the id 7, and whose routing query ends while it waits.
    let over: Arc<dyn Any + Send + Sync> = Arc::new(());
    let lifetime = RequestLifetime {
        expiry: rig.at(1_000),
        branch: Some(Arc::downgrade(&over)),
    };
    let mut asks = query(1, None);
    if let NetworkBody::Request(request) = &mut asks.body {
        request.wire_expr = WireExpr {
            scope: 7,
            suffix: "q".into(),
            mapping: Mapping::Sender,
        };
    }
    rig.sender
        .admit(asks.as_ref(), Some(&lifetime), rig.at(0))
        .unwrap();
    rig.admit(&undeclare_key(7), 1).unwrap();
    drop(over);
    rig.complete_write(10);

    assert!(rig.start_write(10), "the undeclaration waits for a message");
    assert_eq!(rig.seen(), [Seen::Put(DATA, 900, 0), Seen::UndeclareKey(7)]);
    assert_eq!(rig.undelivered(), [(1, UndeliveredReason::Expired)]);
    rig.complete_write(10);
    assert!(!rig.start_write(10 + 10 * CLOSE_MS));
    assert_eq!(rig.closed, None);
    assert_eq!(rig.used(), 0);
}

// The announcement of dropped replies is work like any other: a link that does not take it
// is closed after the close period, also when the sender holds nothing else.
#[test]
fn a_link_that_does_not_take_an_announcement_is_closed() {
    let mut rig = Rig::new(conf());
    // A reply that no budget of the link can hold, while the sender holds nothing.
    let too_large = conf().data_bytes.max(conf().large_bytes) + 1;
    assert_eq!(rig.admit(&reply(5, too_large), 0), Err(Refusal::TooLarge));
    assert!(rig.start_write(0), "the announcement is written");
    assert!(!rig.start_write(CLOSE_MS - 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(CLOSE_MS + 1));
    assert_eq!(rig.closed, Some(CloseReason::NoProgress));
}

// A query with a timeout that no clock can hold is a query like any other.
#[test]
fn a_query_with_an_endless_timeout_is_sent() {
    let mut rig = Rig::new(conf());
    rig.admit(&query(1, Some(Duration::MAX)), 0).unwrap();
    assert_eq!(rig.pump(5), 1);
    assert_eq!(rig.seen(), [Seen::Request(1)]);
    assert_eq!(rig.used(), 0);
}

// C3. When more queries lose replies than can be remembered, the transport is closed: a final
// is never sent as if nothing had been dropped.
#[test]
fn too_many_lost_replies_close_the_transport() {
    let mut rig = Rig::new(HandoverConf {
        reserve_max_bytes: 1 << 20,
        ..conf()
    });
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    let mut closed_at = None;
    for rid in 0..(LOSS_CAPACITY as RequestId + 10) {
        if rig.admit(&reply(rid, 950), 0) == Err(Refusal::Closed) {
            closed_at = Some(rid as usize);
            break;
        }
    }
    assert_eq!(closed_at, Some(LOSS_CAPACITY + 1));
    assert!(!rig.start_write(0));
    assert_eq!(rig.closed, Some(CloseReason::ReserveOverflow));
}

// C3. An undeclaration that waits for a use keeps the age of its admission: it closes the
// transport like a control message that waits in its queue.
#[test]
fn a_parked_undeclaration_keeps_its_age() {
    let mut rig = Rig::new(conf());
    rig.admit(&put_key(DATA, 5 * MTU as usize, 7), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&undeclare_key(7), 1).unwrap();
    assert!(!rig.start_write(CONTROL_MAX_AGE_MS));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(CONTROL_MAX_AGE_MS + 2));
    assert_eq!(rig.closed, Some(CloseReason::ControlAge));
}

// C3. A declaration that names a key expression id uses it like a publication does, until the
// batch that carries it has been written.
#[test]
fn a_declaration_that_names_an_id_counts_as_a_use() {
    let mut rig = Rig::new(conf());
    let subscriber = declare_body(DeclareBody::DeclareSubscriber(DeclareSubscriber {
        id: 1,
        wire_expr: WireExpr {
            scope: 7,
            suffix: "".into(),
            mapping: Mapping::Sender,
        },
    }));
    rig.admit(&subscriber, 0).unwrap();
    assert!(rig.start_write(0));
    // Its write is pending: the undeclaration of the id waits, and the id cannot be declared
    // again.
    rig.admit(&undeclare_key(7), 1).unwrap();
    rig.admit(&declare_key(7), 1).unwrap();
    assert!(!rig.start_write(1));
    assert_eq!(rig.closed, Some(CloseReason::KeyIdReuse));
}

// A link that takes a batch slowly advances: the close period counts from the last part of
// the batch that the link took, not from the start of the batch.
#[test]
fn a_write_that_advances_keeps_the_link() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&put(DATA, 10), 0).unwrap();
    let at = rig.at(CLOSE_MS - 500);
    rig.task.as_mut().unwrap().progressed(at);
    assert!(!rig.start_write(CLOSE_MS + 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(2 * CLOSE_MS - 501));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(2 * CLOSE_MS - 500));
    assert_eq!(rig.closed, Some(CloseReason::NoProgress));
}

// C4. One step sorts a bounded number of handed-over entries, whatever was handed over.
#[test]
fn a_step_does_bounded_work() {
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 64 * 1024,
        ..conf()
    });
    for _ in 0..200 {
        rig.admit(&put(DATA, 1), 0).unwrap();
    }
    assert!(rig.start_write(0));
    assert_eq!(rig.rx.put_sizes().len(), task::QUANTUM);
    rig.complete_write(0);
    rig.pump(0);
    assert_eq!(rig.rx.put_sizes().len(), 200);
}

// A batch takes a bounded number of entries, however many fit it: a step is bounded by a
// number of messages as well as by the bytes of a batch.
#[test]
fn a_batch_takes_a_bounded_number_of_entries() {
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 256 * 1024,
        ..conf()
    });
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    // More small publications than a step takes, all sorted into their queue while the link
    // writes; a batch could hold more of them than a step takes.
    for _ in 0..200 {
        rig.admit(&put(DATA, 1), 0).unwrap();
    }
    for _ in 0..4 {
        assert!(!rig.start_write(0));
    }
    rig.complete_write(0);
    assert!(rig.start_write(0));
    assert_eq!(rig.rx.put_sizes().len(), 1 + task::QUANTUM);
    rig.complete_write(0);
    rig.pump(0);
    assert_eq!(rig.rx.put_sizes().len(), 201);
    assert_eq!(rig.used(), 0);
}

// A step discards a bounded number of expired messages, however many have expired: what the
// examination for age leaves is not all discarded by the building of one batch.
#[test]
fn a_step_discards_a_bounded_number_of_expired_messages() {
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 256 * 1024,
        ..conf()
    });
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    for _ in 0..500 {
        rig.admit(&put(DATA, 1), 0).unwrap();
    }
    for _ in 0..8 {
        assert!(!rig.start_write(0));
    }
    // The link gives the write back when all of them have expired.
    rig.complete_write(MAX_AGE_MS + 1);
    let now = rig.at(MAX_AGE_MS + 1);
    let mut steps = 0;
    while rig.sender.status().expired < 500 {
        let before = rig.sender.status().expired;
        assert!(matches!(
            rig.task.as_mut().unwrap().step(now),
            Step::Again | Step::Idle(_)
        ));
        let discarded = rig.sender.status().expired - before;
        assert!(discarded <= 2 * task::QUANTUM, "{discarded} in one step");
        steps += 1;
        assert!(steps < 1_000);
    }
    assert!(steps >= 500 / (2 * task::QUANTUM));
    assert_eq!(rig.rx.put_sizes(), [900]);
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 0);
}

// A queue is one block of pointers: an entry that is taken out of its middle moves those
// between its place and the nearer end of the queue. A step that gives up queries whose
// branch has ended, deep in a long queue, counts what it moves: it takes out as many as move
// a bounded number of pointers together, not sixty-four however far each one moves. The rest
// is given up in the next steps, and the sender asks to be called for them at once.
#[test]
fn a_step_moves_a_bounded_part_of_a_long_queue() {
    /// The queries on either side of those that are given up: one removal moves that many
    /// pointers, four times what a step moves otherwise.
    const SIDE: usize = 4 * task::QUANTUM * task::QUANTUM;
    const EARLY: usize = 100;
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 64 << 20,
        ..conf()
    });
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    let mut rid = 0;
    let mut ask = |rig: &Rig, n: usize, branch_end_ms: Option<u64>| {
        for _ in 0..n {
            rid += 1;
            match branch_end_ms {
                Some(end) => rig.admit_until(&query(rid, None), 0, end).unwrap(),
                None => rig.admit(&query(rid, None), 0).unwrap(),
            }
        }
    };
    ask(&rig, SIDE, None);
    ask(&rig, EARLY, Some(50));
    ask(&rig, SIDE, None);
    assert!(!rig.start_write(0));
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 2 * SIDE + EARLY + 1);

    // The branches of the hundred in the middle have ended; the others have their age left.
    let now = rig.at(60);
    let mut steps = 0;
    while rig.sender.status().expired < EARLY {
        let before = rig.sender.status().expired;
        let Step::Idle(next) = rig.task.as_mut().unwrap().step(now) else {
            panic!("the link is writing, and nothing closes the sender");
        };
        let given_up = rig.sender.status().expired - before;
        assert!(
            given_up <= 1,
            "{given_up} queries taken out of the middle of {} in one step",
            2 * SIDE + EARLY
        );
        if rig.sender.status().expired < EARLY {
            assert!(next.is_some_and(|next| next <= now), "the rest waits");
        }
        steps += 1;
        assert!(steps <= 2 * EARLY, "the queries are not given up");
    }
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 2 * SIDE + 1);
    let reported = rig.undelivered();
    assert_eq!(reported.len(), EARLY);
    assert!(reported
        .iter()
        .all(
            |(rid, reason)| (SIDE as u32 + 1..=(SIDE + EARLY) as u32).contains(rid)
                && *reason == UndeliveredReason::Expired
        ));
}

// The oldest of the undeclarations that wait decides when the transport is closed for the age
// of a control message; when it has gone, the next one does.
#[test]
fn the_oldest_waiting_undeclaration_decides() {
    let large = 3 * MTU as usize;
    // Two wait at the same time: the first one decides, not the last one.
    let mut rig = Rig::new(conf());
    rig.admit(&put_key(DATA, large, 7), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&undeclare_key(7), 1).unwrap();
    rig.admit(&put_key(Priority::Background, 100, 8), 900)
        .unwrap();
    rig.admit(&undeclare_key(8), 905).unwrap();
    assert!(!rig.start_write(1 + CONTROL_MAX_AGE_MS - 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(1 + CONTROL_MAX_AGE_MS + 1));
    assert_eq!(rig.closed, Some(CloseReason::ControlAge));

    // The first one goes out: the second one decides, with its own age.
    let mut rig = Rig::new(conf());
    rig.admit(&put_key(DATA, large, 7), 0).unwrap();
    assert!(rig.start_write(0));
    rig.admit(&undeclare_key(7), 1).unwrap();
    // A second large message, young enough to be started when the first is through.
    rig.admit(&put_key(Priority::Background, large, 8), 590)
        .unwrap();
    rig.admit(&undeclare_key(8), 595).unwrap();
    // The first large message is written: the undeclaration of its id goes out.
    while !rig.seen().contains(&Seen::UndeclareKey(7)) {
        rig.complete_write(600);
        assert!(rig.start_write(600));
    }
    rig.complete_write(600);
    // The second large message is being written, and the undeclaration of its id waits.
    assert!(rig.start_write(600));
    assert!(!rig.start_write(1 + CONTROL_MAX_AGE_MS + 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(595 + CONTROL_MAX_AGE_MS - 1));
    assert_eq!(rig.closed, None);
    assert!(!rig.start_write(595 + CONTROL_MAX_AGE_MS + 1));
    assert_eq!(rig.closed, Some(CloseReason::ControlAge));
}

// While the link writes, the task goes on sorting what is handed over, a bounded number of
// messages at a time: a control message behind many others is watched for its age from the
// moment it was handed over, not from the end of the write.
#[test]
fn what_is_handed_over_during_a_write_is_sorted() {
    let mut rig = Rig::new(HandoverConf {
        data_bytes: 256 * 1024,
        ..conf()
    });
    rig.admit(&put(DATA, 900), 0).unwrap();
    assert!(rig.start_write(0));
    for _ in 0..4 * task::QUANTUM {
        rig.admit(&put(DATA, 1), 0).unwrap();
    }
    rig.admit(&declare_key(1), 0).unwrap();
    let now = rig.at(0);
    let mut steps = 1;
    while matches!(rig.task.as_mut().unwrap().step(now), Step::Again) {
        steps += 1;
    }
    assert!(steps > 4, "{steps}");
    // Nothing is left to sort: one step at the age limit of the control message decides.
    let late = rig.at(CONTROL_MAX_AGE_MS);
    assert!(matches!(
        rig.task.as_mut().unwrap().step(late),
        Step::Close(CloseReason::ControlAge)
    ));
}

// C4. While the link writes a batch the sender gives no other one, whatever is handed over
// and whatever time passes; it has given the batch away and cannot change it.
#[test]
fn while_a_write_is_pending_no_other_batch_is_given() {
    let mut rig = Rig::new(conf());
    rig.admit(&put(DATA, 100), 0).unwrap();
    assert!(rig.start_write(0));
    let written = rig.writing.as_ref().unwrap().as_slice().to_vec();
    for ms in 1..20 {
        rig.admit(&put(Priority::RealTime, 10), ms).unwrap();
        rig.admit(&declare_key(ms as ExprId), ms).unwrap();
        assert!(!rig.start_write(ms));
    }
    assert_eq!(rig.writing.as_ref().unwrap().as_slice(), written);
    rig.complete_write(50);
    assert!(rig.start_write(50));
}

// C5. A link whose neighbours have used up the process pool still admits control messages and
// finals into its own minimum reserve.
#[test]
fn a_quiet_link_keeps_its_reserve_when_the_process_pool_is_empty() {
    let conf = conf();
    let pool = ProcessPool::new(2 * conf.reserve_min_bytes + 6 * 1024);
    let quiet = Rig::in_pool(conf.clone(), pool.clone()).unwrap();
    let busy = Rig::in_pool(conf.clone(), pool.clone()).unwrap();
    let mut refusal = None;
    for size in [900, 300, 100, 30, 1] {
        loop {
            match busy.admit(&put(DATA, size), 0) {
                Ok(()) => {}
                Err(r) => {
                    refusal = Some(r);
                    break;
                }
            }
        }
    }
    assert_eq!(refusal, Some(Refusal::ProcessLimit));
    let in_use = pool.in_use();
    assert!(pool.total() - in_use < 1 + ENTRY_CHARGE + 64, "{in_use}");
    quiet.admit(&fin(1), 0).unwrap();
    quiet.admit(&declare_key(1), 0).unwrap();
    assert_eq!(pool.in_use(), in_use);
    assert!(quiet.sender.usage().reserve <= conf.reserve_min_bytes);
    // Its publications are refused for the process limit, not for its own budget.
    assert_eq!(quiet.admit(&put(DATA, 900), 0), Err(Refusal::ProcessLimit));
}

// C5. A refusal leaves nothing behind: neither in the budgets of the link nor in the pool.
#[test]
fn a_refusal_gives_everything_back() {
    let rig = Rig::new(conf());
    while rig.admit(&put(DATA, 900), 0).is_ok() {}
    let usage = rig.sender.usage();
    let in_use = rig.pool.in_use();
    assert_eq!(rig.admit(&put(DATA, 950), 0), Err(Refusal::LinkBudget));
    assert_eq!(rig.admit(&put(DATA, 1 << 20), 0), Err(Refusal::TooLarge));
    assert_eq!(
        rig.admit(&put_droppable(DATA, 10), 0),
        Err(Refusal::Droppable)
    );
    assert_eq!(rig.sender.usage(), usage);
    assert_eq!(rig.pool.in_use(), in_use);
}

// C6. A producer that finished encoding after the transport was sealed or closed is refused
// and gives its reservation back itself: nothing is left to a sender that has gone.
#[test]
fn a_commit_after_the_fence_is_refused_and_refunded() {
    let conf = conf();
    // Sealed for an orderly close.
    let mut rig = Rig::new(conf.clone());
    let at = rig.at(0);
    let prepared = rig
        .sender
        .prepare(put(DATA, 500).as_ref(), None, at)
        .unwrap();
    assert!(rig.used() > 0);
    rig.sender.seal();
    assert_eq!(rig.sender.commit(prepared).err(), Some(Refusal::Closed));
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.pool.in_use(), conf.reserve_min_bytes);
    rig.pump(0);
    assert!(rig.flushed);
    assert!(rig.seen().is_empty());
    // Closed by force.
    let mut rig = Rig::new(conf.clone());
    let prepared = rig
        .sender
        .prepare(query(4, None).as_ref(), None, at)
        .unwrap();
    rig.task.take().unwrap().abort();
    assert_eq!(rig.sender.commit(prepared).err(), Some(Refusal::Closed));
    assert_eq!(rig.pool.in_use(), 0);
    assert_eq!(rig.sender.usage(), Usage::default());

    // A producer that gives a prepared message up gives its reservation back, and the query
    // among them is not one that waits to be started.
    let rig = Rig::new(conf);
    for msg in [put(DATA, 500), query(5, None), declare_key(1)] {
        let prepared = rig.sender.prepare(msg.as_ref(), None, at).unwrap();
        assert!(rig.used() > 0);
        drop(prepared);
        assert_eq!(rig.sender.usage(), Usage::default());
    }
    assert!(rig.sender.stop_requests().is_empty());
}

// ---------------------------------------------------------------------------------------------
// Batching (`batching.time_limit` of the transmission queue): a stream of small messages is
// written in a few batches; messages that come one by one are written as they come.

const FILL_MS: u64 = 10;

fn batching() -> HandoverConf {
    HandoverConf {
        data_bytes: 256 * 1024,
        batching: Some(Duration::from_millis(FILL_MS)),
        ..conf()
    }
}

/// Whether the task of the sender has been woken since the last call.
fn woken(sender: &Sender) -> bool {
    use futures::FutureExt;
    sender.wake.notified().now_or_never().is_some()
}

// One small message every millisecond, a step after each, the link free all the time. The
// first four are written as they come. From then on a batch that is not full waits while
// four batches were begun within the time limit: the messages of six milliseconds go in one
// batch, at the moment the oldest of the four batches is a time limit old, and none waits
// longer than that. Everything arrives, in order.
#[test]
fn a_stream_of_small_messages_is_written_in_few_batches() {
    let mut rig = Rig::new(batching());
    let mut written = Vec::new();
    for ms in 0..31 {
        if ms < 30 {
            rig.admit(&put(DATA, 10 + ms as usize), ms).unwrap();
        }
        let before = rig.seen().len();
        let batches = rig.pump(ms);
        let messages = rig.seen().len() - before;
        assert_eq!(batches, (messages > 0) as usize, "at {ms} ms");
        written.push(messages);
    }
    assert_eq!(
        written,
        [
            1, 1, 1, 1, 0, 0, 0, 0, 0, 0, // four as they come, then the batch fills
            7, 1, 1, 1, 0, 0, 0, 0, 0, 0, // written when the first batch is 10 ms old
            7, 1, 1, 1, 0, 0, 0, 0, 0, 0, //
            6
        ],
        "messages written by the step of each millisecond"
    );
    assert_eq!(
        rig.seen(),
        (0..30)
            .map(|i| Seen::Put(DATA, 10 + i, 0))
            .collect::<Vec<_>>()
    );
    assert_eq!(rig.used(), 0);
}

// The step that lets a batch fill asks to be called again when the wait is over, or sooner
// for what the sender watches anyway.
#[test]
fn a_batch_that_fills_has_its_timer() {
    let mut rig = Rig::new(batching());
    for ms in 0..4 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), 1);
    }
    rig.admit(&put(DATA, 10), 4).unwrap();
    let task = rig.task.as_mut().unwrap();
    assert!(
        matches!(task.step(rig.t0 + Duration::from_millis(4)), Step::Idle(Some(at)) if at == rig.t0 + Duration::from_millis(FILL_MS)),
        "the step does not wait until the oldest of the four batches is a time limit old"
    );
    // A query whose routing branch ends before that is given up at its own time.
    rig.admit_until(&query(7, None), 5, 6).unwrap();
    let task = rig.task.as_mut().unwrap();
    assert!(
        matches!(task.step(rig.t0 + Duration::from_millis(5)), Step::Idle(Some(at)) if at == rig.t0 + Duration::from_millis(6)),
        "the wait for a batch to fill hides the end of a query"
    );
}

// Fewer than four batches within the time limit: every message is written by the step that
// follows its admission, however long that goes on.
#[test]
fn messages_that_come_one_by_one_are_written_as_they_come() {
    let mut rig = Rig::new(batching());
    for i in 0..40 {
        let ms = 4 * i;
        rig.admit(&put(DATA, 10 + i as usize), ms).unwrap();
        assert_eq!(rig.pump(ms), 1, "the message admitted at {ms} ms waited");
    }
    assert_eq!(rig.seen().len(), 40);
    // Without batching nothing waits, whatever the pace.
    let mut rig = Rig::new(HandoverConf {
        batching: None,
        ..batching()
    });
    for ms in 0..40 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), 1, "the message admitted at {ms} ms waited");
    }
}

// What would fill a batch, or a step, does not wait; nor does anything once the sender is
// sealed.
#[test]
fn a_full_batch_does_not_wait() {
    let begin = |rig: &mut Rig| {
        for ms in 0..4 {
            rig.admit(&put(DATA, 10), ms).unwrap();
            assert_eq!(rig.pump(ms), 1);
        }
        rig.admit(&put(DATA, 10), 4).unwrap();
        assert_eq!(rig.pump(4), 0, "the fifth batch did not wait");
    };
    // As many messages as a step takes.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    for _ in 0..task::QUANTUM - 1 {
        // Small enough to be far from a batch of bytes together.
        rig.admit(&put(DATA, 1), 4).unwrap();
    }
    assert!(rig.pump(4) >= 1, "a step's worth of messages waited");
    assert_eq!(rig.seen().len(), 4 + task::QUANTUM);
    // As many bytes as a batch takes.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    rig.admit(&put(DATA, MTU as usize - 100), 4).unwrap();
    rig.admit(&put(DATA, 200), 4).unwrap();
    assert_eq!(rig.pump(4), 1, "more than a batch of bytes waited");
    // What did not fit the batch is less than a batch again, and waits in its turn.
    assert_eq!(rig.seen().len(), 6);
    assert_eq!(rig.pump(FILL_MS), 0);
    assert_eq!(rig.pump(FILL_MS + 1), 1);
    assert_eq!(rig.seen().len(), 7);
    // A message longer than a batch, and the small one behind it: the fragments do not wait
    // for the batch of the small one to fill.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    rig.admit(&put(DATA, 3 * MTU as usize), 4).unwrap();
    rig.admit(&put(DATA, 20), 4).unwrap();
    assert!(rig.pump(4) >= 4, "a fragmented message waited");
    assert_eq!(rig.seen().len(), 6);
    assert_eq!(rig.seen()[5], Seen::Put(DATA, 3 * MTU as usize, 0));
    // Sealed: what is queued is flushed.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    rig.sender.seal();
    assert_eq!(rig.pump(4), 1, "a sealed sender let a batch fill");
    assert!(rig.flushed);
    assert_eq!(rig.seen().len(), 5);
}

// The wait is a matter of one priority. A message of a higher priority that comes alone, a
// declaration among them, is written as it comes, and takes with it what waited below it; a
// query of the priority of the stream waits with the stream.
#[test]
fn a_message_does_not_wait_for_the_batches_of_a_lower_priority() {
    let begin = |rig: &mut Rig| {
        for ms in 0..4 {
            rig.admit(&put(DATA, 10), ms).unwrap();
            assert_eq!(rig.pump(ms), 1);
        }
        rig.admit(&put(DATA, 10), 4).unwrap();
        assert_eq!(rig.pump(4), 0, "the fifth batch did not wait");
    };
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    let _ = woken(&rig.sender);
    rig.admit(&put(Priority::Background, 10), 5).unwrap();
    assert!(
        !woken(&rig.sender),
        "a message of a lower priority woke a task that waits for its timer"
    );
    rig.admit(&put(Priority::InteractiveHigh, 20), 5).unwrap();
    assert!(
        woken(&rig.sender),
        "a message of a higher priority did not wake the task that lets a lower one fill"
    );
    assert_eq!(rig.pump(5), 1, "a message waited for a lower priority");
    assert_eq!(
        rig.seen()[4..],
        [
            Seen::Put(Priority::InteractiveHigh, 20, 0),
            Seen::Put(DATA, 10, 0),
            Seen::Put(Priority::Background, 10, 0)
        ]
    );
    // The stream below goes on waiting as before, by its own batches.
    rig.admit(&put(DATA, 10), 6).unwrap();
    assert_eq!(rig.pump(6), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    // A declaration.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    let _ = woken(&rig.sender);
    rig.admit(&declare_key(3), 5).unwrap();
    assert!(
        woken(&rig.sender),
        "a declaration did not wake the task that lets a batch fill"
    );
    assert_eq!(rig.pump(5), 1, "a declaration waited for a lower priority");
    assert_eq!(rig.seen().len(), 6);
    // A query of the priority of the stream.
    let mut rig = Rig::new(batching());
    begin(&mut rig);
    rig.admit(&query(9, None), 5).unwrap();
    assert_eq!(rig.pump(5), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().len(), 6);
    // Four messages of a higher priority that follow each other closely wait for their own.
    let mut rig = Rig::new(batching());
    for ms in 0..4 {
        rig.admit(&put(Priority::RealTime, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), 1);
    }
    rig.admit(&put(Priority::RealTime, 10), 4).unwrap();
    assert_eq!(rig.pump(4), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
}

// While the task lets a batch fill it has set its timer: a message that is handed over does
// not wake it, a step's worth of them does, and so does every message again once the task
// has stepped.
#[test]
fn a_message_does_not_wake_a_sender_that_lets_a_batch_fill() {
    let mut rig = Rig::new(batching());
    for ms in 0..5 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        assert!(
            woken(&rig.sender),
            "the message at {ms} ms did not wake the task"
        );
        assert_eq!(rig.pump(ms), (ms < 4) as usize);
    }
    // One message is queued: 62 more leave the batch short of a step's worth, the next
    // makes it.
    for i in 1..task::QUANTUM - 1 {
        rig.admit(&put(DATA, 1), 5).unwrap();
        assert!(
            !woken(&rig.sender),
            "message {i} woke a task that waits for its timer"
        );
    }
    rig.admit(&put(DATA, 1), 5).unwrap();
    assert!(
        woken(&rig.sender),
        "a step's worth of messages did not wake the task"
    );
    // A step's worth is written at once; one message more waits in its turn, and is
    // written when the task steps after its time.
    rig.admit(&put(DATA, 1), 5).unwrap();
    let _ = woken(&rig.sender);
    assert_eq!(rig.pump(5), 1);
    assert!(!woken(&rig.sender));
    assert_eq!(rig.seen().len(), 4 + task::QUANTUM);
    assert_eq!(rig.pump(30), 1);
    rig.admit(&put(DATA, 10), 30).unwrap();
    assert!(
        woken(&rig.sender),
        "a message did not wake a task that had stepped"
    );
    // Sealing and closing wake it whatever it waits for.
    let mut rig = Rig::new(batching());
    for ms in 0..5 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        rig.pump(ms);
    }
    let _ = woken(&rig.sender);
    rig.sender.seal();
    assert!(woken(&rig.sender), "the seal did not wake the task");
    // What the task took before it began to wait does not count as handed over since.
    let mut rig = Rig::new(batching());
    for i in 0..40 {
        rig.admit(&put(DATA, 100), 20 * i).unwrap();
        assert_eq!(rig.pump(20 * i), 1);
    }
    for ms in 800..805 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), (ms < 804) as usize);
    }
    let _ = woken(&rig.sender);
    rig.admit(&put(DATA, 10), 805).unwrap();
    assert!(
        !woken(&rig.sender),
        "a message woke a task that waits, for what was handed over before the wait"
    );
}

// What is handed over while the task lets a batch fill wakes it as soon as it fills the batch:
// a full batch is written at once, not at the timer, however few messages make it.
#[test]
fn messages_that_fill_the_batch_wake_a_sender_that_lets_it_fill() {
    let mut rig = Rig::new(batching());
    for ms in 0..5 {
        rig.admit(&put(DATA, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), (ms < 4) as usize);
    }
    let _ = woken(&rig.sender);
    // Three quarters of a batch with the small message that waits: not full.
    let quarter = MTU as usize / 4;
    for i in 1..=3 {
        rig.admit(&put(DATA, quarter), 5).unwrap();
        assert!(
            !woken(&rig.sender),
            "message {i} woke a task whose batch is not full"
        );
    }
    rig.admit(&put(DATA, quarter), 5).unwrap();
    assert!(
        woken(&rig.sender),
        "a batch of bytes did not wake the task that lets a batch fill"
    );
    // The batch goes at once with what fits it; the rest follows as the link takes it.
    assert!(rig.pump(5) >= 1, "a full batch waited for the timer");
    rig.pump(30);
    let seen = rig.seen();
    assert_eq!(seen.len(), 9);
    assert!(seen[5..]
        .iter()
        .all(|seen| *seen == Seen::Put(DATA, quarter, 0)));
}

// ---------------------------------------------------------------------------------------------
// Batching: what a wait is decided from, and what is then written. The wait is decided from
// what is queued; a batch counts for what it carries.

/// A query of this priority.
fn query_at(priority: Priority, rid: RequestId) -> NetworkMessage {
    let mut msg = query(rid, None);
    if let NetworkBody::Request(request) = &mut msg.body {
        request.ext_qos = ext::QoSType::new(priority, CongestionControl::Block, false);
    }
    msg
}

/// Hands over a query of this priority that nobody waits for any more: it is not started.
fn admit_over(rig: &Rig, priority: Priority, rid: RequestId, ms: u64) {
    let asked: Arc<dyn Any + Send + Sync> = Arc::new(());
    let lifetime = RequestLifetime {
        expiry: rig.at(ms + 1_000),
        branch: Some(Arc::downgrade(&asked)),
    };
    rig.sender
        .admit(
            query_at(priority, rid).as_ref(),
            Some(&lifetime),
            rig.at(ms),
        )
        .unwrap();
}

/// One message of this priority a millisecond, from 0 ms on, each written as it comes.
fn one_by_one(rig: &mut Rig, priority: Priority, messages: u64) {
    for ms in 0..messages {
        rig.admit(&put(priority, 10), ms).unwrap();
        assert_eq!(rig.pump(ms), 1);
    }
}

// The batches that make a priority wait are those that began with a message of it on the
// link. Queries of a higher priority that are given up while a batch is built were first in
// the queues and are not in the batch: batches that carried nothing but a publication of the
// lowest priority do not make a message of the higher priority wait, and they do make the
// lowest priority wait.
#[test]
fn a_batch_counts_for_the_priority_of_its_first_message() {
    let (high, low) = (Priority::InteractiveHigh, Priority::Background);
    let mut rig = Rig::new(batching());
    rig.admit(&put(low, 10), 0).unwrap();
    assert!(rig.start_write(0));
    for round in 0..4_u64 {
        // While the link writes: one query more than a step gives up for its age, their
        // branch ending a millisecond later, and a publication of the lowest priority.
        let (admitted, branch_end) = (2 * round, 2 * round + 1);
        for i in 0..task::QUANTUM as u64 + 1 {
            let query = query_at(high, (100 * round + i) as RequestId);
            rig.admit_until(&query, admitted, branch_end).unwrap();
        }
        rig.admit(&put(low, 20 + round as usize), admitted).unwrap();
        assert!(!rig.start_write(admitted));
        // The write completes when the branches have ended. The step gives up a step's
        // worth of the queries for their age; the last one is first in the queues when the
        // batch is built, and is given up there.
        rig.complete_write(branch_end);
        assert!(
            rig.start_write(branch_end),
            "round {round}: the publication was not written"
        );
    }
    rig.complete_write(7);
    assert_eq!(rig.sender.status().expired, 4 * (task::QUANTUM + 1));
    assert_eq!(
        rig.seen(),
        [10, 20, 21, 22, 23].map(|size| Seen::Put(low, size, 0)),
        "five batches within the time limit, each with one publication of the lowest priority"
    );
    // A message of the higher priority comes alone.
    rig.admit(&put(high, 99), 7).unwrap();
    assert!(
        rig.start_write(7),
        "a message waited for batches that carried a lower priority only"
    );
    rig.complete_write(7);
    // The batches were of the lowest priority: its next message waits for the oldest of
    // the last four, begun at 1 ms.
    rig.admit(&put(low, 30), 8).unwrap();
    assert_eq!(
        rig.pump(8),
        0,
        "the batches did not count for the priority that they carried"
    );
    assert_eq!(rig.pump(FILL_MS), 0);
    assert_eq!(rig.pump(FILL_MS + 1), 1);
}

// The same for a query that is not started for another reason than its age, and when what
// follows the discarded query in the batch is a fragment of a long message: three batches of
// a priority within the time limit, a fourth that carries nothing of that priority although a
// query of it was first in the queues; a message of that priority that follows is the fourth
// of its priority, and is written as it comes.
#[test]
fn a_batch_does_not_count_for_a_query_that_is_not_started() {
    let (high, low) = (Priority::InteractiveHigh, Priority::Background);
    let fourth_is_written_as_it_comes = |rig: &mut Rig, what: &str| {
        rig.admit(&put(high, 99), 4).unwrap();
        assert_eq!(
            rig.pump(4),
            1,
            "{what}: a message waited for a batch that carried nothing of its priority"
        );
        assert_eq!(rig.seen().last(), Some(&Seen::Put(high, 99, 0)));
        // The next one is the fifth within the time limit.
        rig.admit(&put(high, 98), 5).unwrap();
        assert_eq!(rig.pump(5), 0, "{what}");
        assert_eq!(rig.pump(FILL_MS), 1, "{what}");
        assert_eq!(rig.used(), 0, "{what}");
    };

    // Nobody waits for the query any more.
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, high, 3);
    admit_over(&rig, high, 7, 3);
    rig.admit(&put(low, 20), 3).unwrap();
    assert_eq!(rig.pump(3), 1);
    assert_eq!(rig.seen().last(), Some(&Seen::Put(low, 20, 0)));
    assert_eq!(rig.undelivered(), [(7, UndeliveredReason::Expired)]);
    fourth_is_written_as_it_comes(&mut rig, "a query that is over");

    // The queries were stopped with their face.
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, high, 3);
    rig.admit_until(&query_at(high, 7), 3, 1_000).unwrap();
    rig.admit(&put(low, 20), 3).unwrap();
    assert_eq!(rig.sender.stop_requests().len(), 1);
    assert_eq!(rig.pump(3), 1);
    assert_eq!(rig.seen().last(), Some(&Seen::Put(low, 20, 0)));
    fourth_is_written_as_it_comes(&mut rig, "a query that was stopped");

    // The batch carries a fragment of a message of the lowest priority.
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, high, 3);
    rig.admit(&put(low, 3 * MTU as usize), 3).unwrap();
    assert!(rig.start_write(3));
    rig.complete_write(3);
    admit_over(&rig, high, 7, 3);
    assert!(rig.pump(3) >= 3);
    assert_eq!(
        rig.seen().last(),
        Some(&Seen::Put(low, 3 * MTU as usize, 0))
    );
    fourth_is_written_as_it_comes(&mut rig, "a fragment behind a query that is over");
}

// A batch that carries several priorities counts for the first of them, and for no other.
#[test]
fn a_batch_of_several_priorities_counts_for_the_first() {
    let (high, low) = (Priority::InteractiveHigh, Priority::Background);
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, low, 3);
    rig.admit(&put(low, 20), 3).unwrap();
    rig.admit(&put(high, 30), 3).unwrap();
    assert_eq!(rig.pump(3), 1);
    assert_eq!(
        rig.seen()[3..],
        [Seen::Put(high, 30, 0), Seen::Put(low, 20, 0)]
    );
    // It was not the fourth batch of the lower priority: the next message of that priority
    // is written as it comes, and the one after it waits.
    rig.admit(&put(low, 21), 4).unwrap();
    assert_eq!(
        rig.pump(4),
        1,
        "a batch counted for a priority that it did not begin with"
    );
    rig.admit(&put(low, 22), 5).unwrap();
    assert_eq!(rig.pump(5), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
}

// The fragments of a message longer than a batch are batches of its priority, one each: a
// message of that priority that follows them closely waits as it does behind a stream; one of
// another priority does not.
#[test]
fn the_fragments_of_a_message_count_as_batches_of_its_priority() {
    let mut rig = Rig::new(batching());
    rig.admit(&put(DATA, 4 * MTU as usize), 0).unwrap();
    assert!(rig.pump(0) >= 4);
    rig.admit(&put(DATA, 10), 1).unwrap();
    assert_eq!(
        rig.pump(1),
        0,
        "the batch behind four fragments of its priority did not wait"
    );
    rig.admit(&put(Priority::Background, 10), 1).unwrap();
    assert_eq!(rig.pump(1), 0);
    rig.admit(&put(Priority::InteractiveHigh, 10), 1).unwrap();
    assert_eq!(rig.pump(1), 1);
    assert_eq!(rig.seen().len(), 4);
    assert_eq!(rig.pump(FILL_MS), 0);
    assert_eq!(rig.used(), 0);
}

/// As many milliseconds as batches may be begun within the time limit.
const FILL_AFTER_MS: u64 = task::FILL_AFTER as u64;

// A step that writes nothing begins no batch: queries that are given up one after the other,
// with nothing else to write, do not make the message that follows them wait.
#[test]
fn a_step_that_writes_nothing_counts_as_no_batch() {
    let high = Priority::InteractiveHigh;
    let mut rig = Rig::new(batching());
    for ms in 0..2 * FILL_AFTER_MS {
        admit_over(&rig, high, ms as RequestId, ms);
        assert_eq!(rig.pump(ms), 0);
    }
    assert_eq!(rig.undelivered().len(), 2 * FILL_AFTER_MS as usize);
    rig.admit(&put(high, 10), 2 * FILL_AFTER_MS).unwrap();
    assert_eq!(rig.pump(2 * FILL_AFTER_MS), 1);
    assert_eq!(rig.used(), 0);
}

// A query that has expired does not make a batch wait, although the wait is decided from
// what is queued and the query is still queued when a step could not give up everything that
// had expired: that step asks to be called again at once, for the query, and the next one
// decides without it.
#[test]
fn what_has_expired_does_not_make_a_batch_wait() {
    let (high, low) = (Priority::InteractiveHigh, Priority::Background);
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, high, 4);
    // While the link writes: one query of the high priority more than a step gives up, and
    // a publication of the lowest priority.
    rig.admit(&put(low, 10), 4).unwrap();
    assert!(rig.start_write(4));
    for rid in 0..task::QUANTUM as RequestId + 1 {
        rig.admit_until(&query_at(high, rid), 4, 5).unwrap();
    }
    rig.admit(&put(low, 20), 4).unwrap();
    assert!(!rig.start_write(4));
    rig.complete_write(5);
    // One query is left when the wait is decided, and its priority has had four batches
    // within the time limit.
    let now = rig.at(5);
    let task = rig.task.as_mut().unwrap();
    assert!(
        matches!(task.step(now), Step::Idle(Some(at)) if at <= now),
        "the step does not ask to be called at once for a query that has expired"
    );
    assert_eq!(rig.pump(5), 1, "a message waited behind an expired query");
    assert_eq!(rig.seen().last(), Some(&Seen::Put(low, 20, 0)));
    assert_eq!(rig.sender.status().expired, task::QUANTUM + 1);
}

// The wait is decided by the highest priority that has something queued, before anything is
// built. When that is a query that will not be started, what is queued below it waits with it
// until the batches of the higher priority allow one more: less than the time limit. The
// batch that is written then carries the lower priority only, and counts for it.
#[test]
fn what_is_queued_below_a_query_that_is_not_started_waits_with_it() {
    let (high, low) = (Priority::InteractiveHigh, Priority::Background);
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, high, 4);
    admit_over(&rig, high, 7, 4);
    rig.admit(&put(low, 20), 4).unwrap();
    let now = rig.at(4);
    let task = rig.task.as_mut().unwrap();
    assert!(
        matches!(task.step(now), Step::Idle(Some(at)) if at == rig.t0 + Duration::from_millis(FILL_MS)),
        "the wait is not that of the priority of the query"
    );
    // The query is given up when the batch is built, not before.
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.pump(FILL_MS - 1), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().last(), Some(&Seen::Put(low, 20, 0)));
    assert_eq!(rig.undelivered(), [(7, UndeliveredReason::Expired)]);
    // That batch was not one of the higher priority: the oldest of its four is a time limit
    // old, and a message of it is written as it comes.
    rig.admit(&put(high, 30), FILL_MS).unwrap();
    assert_eq!(
        rig.pump(FILL_MS),
        1,
        "a batch counted for the priority of a query that was not in it"
    );
    assert_eq!(rig.used(), 0);
}

/// Four batches of this priority within the time limit, and a fifth message that waits for
/// the timer of the first: `FILL_MS`.
fn stream(rig: &mut Rig, priority: Priority) {
    one_by_one(rig, priority, 4);
    rig.admit(&put(priority, 10), 4).unwrap();
    assert_eq!(rig.pump(4), 0, "the fifth batch did not wait");
}

// The bytes that wake a task whose batch fills are the bytes that the messages bring to the
// batch: queries, which keep room in front of their head, wake it when their encoding fills
// the batch, not before.
#[test]
fn queries_wake_a_sender_when_their_encoding_fills_the_batch() {
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    let _ = woken(&rig.sender);
    let mut room = MTU as usize - encoded_len(put(DATA, 10).as_ref());
    let mut queries = 0;
    loop {
        let query = query(queries, None);
        let len = encoded_len(query.as_ref());
        rig.admit(&query, 5).unwrap();
        queries += 1;
        if len >= room {
            break;
        }
        room -= len;
        assert!(
            !woken(&rig.sender),
            "query {queries} woke a task whose batch has room for {room} bytes more"
        );
    }
    assert!((queries as usize) < task::QUANTUM - 1, "{queries}");
    assert!(
        woken(&rig.sender),
        "a batch of bytes did not wake the task that lets a batch fill"
    );
    assert!(rig.pump(5) >= 1);
}

// What the task has taken and not yet sorted does not wait for a timer: a step lets a batch
// fill only when everything that was handed over before it is in the queues. Here a step's
// worth of queries that are given up at once is in front of a message of a higher priority;
// the step that gave the queries up must not sleep on the message.
#[test]
fn what_is_not_sorted_yet_does_not_wait_for_the_timer() {
    let high = Priority::InteractiveHigh;
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    for rid in 0..task::QUANTUM as RequestId {
        rig.admit_until(&query(rid, None), 5, 5).unwrap();
    }
    rig.admit(&put(high, 30), 5).unwrap();
    assert!(
        rig.pump(5) >= 1,
        "a message that the task had taken waited for the timer of a lower priority"
    );
    assert!(rig.seen().contains(&Seen::Put(high, 30, 0)));
    assert_eq!(rig.sender.status().expired, task::QUANTUM);
}

// A message that is handed over between the moment the task took what was handed over and the
// moment it begins to wait is not among what the wait was decided from, and is not counted
// by the sender as handed over during the wait either. It has woken the task: the wake-up is
// there when the task begins to wait, and the step that follows takes the message.
#[test]
fn a_message_handed_over_before_the_wait_began_has_woken_the_task() {
    let high = Priority::InteractiveHigh;
    let mut rig = Rig::new(batching());
    one_by_one(&mut rig, DATA, 4);
    // A step's worth of queries that are given up at once, and a publication behind them:
    // the first step takes them all, sorts and gives up the queries, and asks for another.
    for rid in 0..task::QUANTUM as RequestId {
        rig.admit_until(&query(rid, None), 5, 5).unwrap();
    }
    rig.admit(&put(DATA, 10), 5).unwrap();
    let now = rig.at(5);
    assert!(matches!(rig.task.as_mut().unwrap().step(now), Step::Again));
    let _ = woken(&rig.sender);
    // Handed over now. The second step sorts the publication and begins to wait for the
    // batch of its priority without having looked at what was handed over since the first.
    rig.admit(&put(high, 30), 5).unwrap();
    assert!(matches!(
        rig.task.as_mut().unwrap().step(now),
        Step::Idle(Some(at)) if at == rig.t0 + Duration::from_millis(FILL_MS)
    ));
    assert!(
        woken(&rig.sender),
        "a message that the wait was decided without has not woken the task"
    );
    assert_eq!(rig.pump(5), 1);
    assert_eq!(
        rig.seen()[4..],
        [Seen::Put(high, 30, 0), Seen::Put(DATA, 10, 0)]
    );
}

// "Less than a batch" is counted in the bytes of the messages, without what a batch adds to
// them (the header of a frame). Messages that leave a batch short of one byte wait like any
// batch that is not full, although one batch does not take them: the first goes when the
// wait is over, the second with the next batch that its priority may begin. Neither waits as
// long as the time limit.
#[test]
fn a_batch_is_measured_without_its_frame_headers() {
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    let _ = woken(&rig.sender);
    let room = MTU as usize - encoded_len(put(DATA, 10).as_ref());
    let size = (1..room)
        .rev()
        .find(|size| encoded_len(put(DATA, *size).as_ref()) == room - 1)
        .unwrap();
    rig.admit(&put(DATA, size), 5).unwrap();
    assert!(!woken(&rig.sender));
    assert_eq!(rig.pump(5), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().len(), 5);
    assert_eq!(rig.pump(FILL_MS + 1), 1);
    assert_eq!(rig.seen().len(), 6);
}

// A query that is handed over while the task lets a batch of its priority fill does not wake
// it, and the task had set its timer without it. When its routing branch ends before the
// timer, the query is given up when the wait is over: later than the end of its branch by
// less than the time limit, and it is never started.
#[test]
fn a_query_handed_over_during_a_wait_is_given_up_when_the_wait_is_over() {
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    let _ = woken(&rig.sender);
    rig.admit_until(&query(7, None), 5, 6).unwrap();
    assert!(!woken(&rig.sender));
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().len(), 5);
    assert!(!rig.seen().contains(&Seen::Request(7)));
    assert_eq!(rig.undelivered(), [(7, UndeliveredReason::Expired)]);
    assert_eq!(rig.used(), 0);
}

// A close that a producer asks for while the task lets a batch fill wakes the task, whatever
// the priority of the message that overflowed the reserve.
#[test]
fn a_close_wakes_a_sender_that_lets_a_batch_fill() {
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    let _ = woken(&rig.sender);
    // Finals of the priority of the stream: they wait with it, until the reserve is full.
    let mut finals = 0;
    while rig.admit(&fin(finals), 5).is_ok() {
        finals += 1;
        assert!(!woken(&rig.sender), "final {finals} woke the task");
        assert!((finals as usize) < task::QUANTUM - 2);
    }
    assert!(finals >= 8, "{finals}");
    assert!(woken(&rig.sender), "the close did not wake the task");
    assert!(!rig.start_write(5));
    assert_eq!(rig.closed, Some(CloseReason::ReserveOverflow));
}

// Stopping the queries wakes a task that lets a batch fill. The queries that were stopped are
// returned at once, never written and not reported a second time; what the task holds of
// them it gives back when it next builds a batch, which is when the wait is over.
#[test]
fn stopping_the_queries_wakes_a_sender_that_lets_a_batch_fill() {
    let mut rig = Rig::new(batching());
    stream(&mut rig, DATA);
    rig.admit_until(&query(7, None), 5, 1_000).unwrap();
    assert_eq!(rig.pump(5), 0);
    let _ = woken(&rig.sender);
    let stopped: Vec<_> = rig
        .sender
        .stop_requests()
        .into_iter()
        .map(|u| (u.rid, u.reason))
        .collect();
    assert_eq!(stopped, [(7, UndeliveredReason::NotDelivered)]);
    assert!(
        woken(&rig.sender),
        "stopping the queries did not wake the task"
    );
    assert_eq!(rig.pump(5), 0);
    assert!(rig.used() > 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().len(), 5);
    assert!(rig.undelivered().is_empty());
    assert_eq!(rig.used(), 0);
    assert_eq!(rig.task.as_ref().unwrap().nodes(), 0);
}

// Without QoS a transport has one queue, and so one history of batches: a declaration waits
// with a stream of publications like any message of the priority of a stream, for less than
// the time limit.
#[test]
fn without_qos_a_declaration_waits_with_the_stream() {
    let mut rig = Rig::new(HandoverConf {
        is_qos: false,
        ..batching()
    });
    stream(&mut rig, DATA);
    let _ = woken(&rig.sender);
    rig.admit(&declare_key(3), 5).unwrap();
    assert!(!woken(&rig.sender));
    assert_eq!(rig.pump(5), 0);
    assert_eq!(rig.pump(FILL_MS), 1);
    assert_eq!(rig.seen().len(), 6);
}
