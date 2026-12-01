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

//! The part of the sender that its task owns: the queues, the order of emission, batches,
//! fragments, ages and the decision to close.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, LinkedList, VecDeque},
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};

use zenoh_buffers::{
    reader::{AdvanceableReader, HasReader, Reader},
    writer::{BacktrackableWriter, HasWriter, Writer},
    ZBuf,
};
use zenoh_codec::{RCodec, WCodec, Zenoh080, Zenoh080Bounded};
use zenoh_protocol::{
    common::iext,
    core::{CongestionControl, Encoding, ExprId, ExprLen, Priority, Reliability, WireExpr},
    network::{ext, request, NetworkBody, NetworkMessage, NetworkMessageExt, RequestId, Response},
    transport::{
        fragment::{self, FragmentHeader},
        frame::{self, FrameHeader},
    },
    zenoh::{self, ResponseBody},
};

use super::{
    encoded_len, loss_charge, Charge, Class, CloseReason, Entry, Fill, Item, PoolKind, Sender,
    Start, UndeliveredReason, ENTRY_CHARGE, HEAD_ROOM, LOSS_CAPACITY, LOSS_CHARGE, REPLIES_DROPPED,
};
use crate::common::{
    batch::{Encode, WBatch},
    priority::TransportPriorityTx,
};

/// What one step does at most: entries sorted into the queues, entries examined for their
/// age, entries taken for a batch, and entries discarded when the sender ends.
pub(crate) const QUANTUM: usize = 64;

/// The batches that may be begun for one priority within one `batching.time_limit` before a
/// batch that is not full waits to be filled: messages that come one by one, however closely,
/// are written as they come; a stream of small messages is written in a few batches.
pub(crate) const FILL_AFTER: usize = 4;

/// When the last [`FILL_AFTER`] batches that began with a message of one priority were begun:
/// the batches whose first frame or fragment, as it was given to the link, is of that priority.
/// A message that was first in the queues and was discarded while the batch was built is not
/// in the batch, and the batch does not count for its priority.
#[derive(Default)]
struct Begun {
    at: [Option<Instant>; FILL_AFTER],
    /// The place of the next one, which is the place of the oldest.
    next: usize,
}

impl Begun {
    fn push(&mut self, now: Instant) {
        self.at[self.next] = Some(now);
        self.next = (self.next + 1) % FILL_AFTER;
    }

    /// The oldest of them, once there are [`FILL_AFTER`].
    fn oldest(&self) -> Option<Instant> {
        self.at[self.next]
    }
}

/// What the task of the sender does next.
pub(crate) enum Step {
    /// Write this batch, then give it back with [`SenderTask::written`]. Until then `step`
    /// gives no other batch.
    Write(WBatch),
    /// More work is ready: call `step` again without waiting.
    Again,
    /// Nothing to write now. Call `step` again at the given instant, or when something is
    /// handed over, or when the pending write completes.
    Idle(Option<Instant>),
    /// The transport must be closed. The decision is final: every later `step` returns it.
    Close(CloseReason),
    /// After [`Sender::seal`]: everything handed over before the seal has been written.
    Flushed,
}

/// What [`SenderTask::build`] made of a batch.
struct Built {
    /// The queue of the first frame or fragment that it wrote into the batch: the priority
    /// that the batch begins with. `None`: the batch is empty.
    first: Option<usize>,
    /// It stopped at a step's worth of entries, with more in the queues.
    more: bool,
}

/// A message longer than a batch, some fragments of which have been given to the link.
struct Emission {
    entry: Box<Entry>,
    bytes: ZBuf,
    len: usize,
    offset: usize,
}

/// A queue keeps the room of at most four times what it holds, and of this many entries.
const MIN_CAPACITY: usize = 32;

/// Gives back the room that a queue keeps for entries that have left it: what a burst needed
/// is not kept after the burst. The queue is moved to a smaller room for that: the entries
/// that it still holds, fewer than a quarter of the room that it had, are copied. A queue
/// that loses its entries one by one is moved again only when it holds half of what it held
/// at the last move.
fn trim<T>(queue: &mut VecDeque<T>) {
    if queue.capacity() > MIN_CAPACITY && queue.len() < queue.capacity() / 4 {
        queue.shrink_to((queue.len() * 2).max(MIN_CAPACITY));
    }
}

/// What taking an entry out of a queue at `at` counts for in a step, besides the entry
/// itself. A queue is one block of pointers: those between `at` and the nearer end of the
/// queue are moved. They count as one entry for each [`QUANTUM`] of them, so that a step which
/// takes entries out of the middle of a long queue moves a bounded number of pointers, and
/// what one removal moves on top.
fn moved(queue: &VecDeque<Box<Entry>>, at: usize) -> usize {
    at.min(queue.len().saturating_sub(at)) / QUANTUM
}

#[derive(Default)]
struct Lane {
    /// Every entry of the queue is charged to a budget: one that is discarded leaves the
    /// queue, wherever it stands, when its charge is given back.
    queue: VecDeque<Box<Entry>>,
    emitting: Option<Emission>,
    /// The entries at the front that have been examined for their age, and stay: control
    /// messages, finals and the error replies that stand for dropped replies.
    swept: usize,
    begun: Begun,
}

pub(crate) struct SenderTask {
    sender: Arc<Sender>,
    priorities: Vec<TransportPriorityTx>,
    /// Handed over, not yet sorted into the lanes.
    unclassified: LinkedList<Item>,
    /// One queue per priority (one in all without QoS), in the order of admission.
    lanes: Vec<Lane>,
    /// Messages not yet written that refer to a key expression id of the sender. This table,
    /// the next one and the two ordered sets grow with the traffic: each gives the room of an
    /// entry back when the entry leaves, without moving the others.
    key_uses: BTreeMap<ExprId, u32>,
    /// Undeclarations that wait for the last use of their id.
    parked: BTreeMap<ExprId, Box<Entry>>,
    /// The same by admission: the oldest first.
    parked_ages: BTreeSet<(Instant, ExprId)>,
    /// The queued queries whose routing branch ends before their age limit, by that end, with
    /// their place (`seq`) in the queue of their lane: the first is the next to be given up.
    early: BTreeSet<(Instant, u64, usize)>,
    /// The next `seq`.
    taken: u64,
    /// Queries some replies of which were dropped and that have their error reply in front of
    /// their final: they get no second one. A query leaves when its final has been written.
    /// Each holds `LOSS_CHARGE` of the reserve.
    lost: HashSet<RequestId>,
    /// `None` while the link writes it.
    batch: Option<WBatch>,
    /// The sender was told that the task lets a batch fill.
    filling: bool,
    /// The entries whose last byte is in the batch being written.
    // An entry is boxed once, when it is admitted, and moves between the queues as a pointer.
    #[allow(clippy::vec_box)]
    flight: Vec<Box<Entry>>,
    /// The last completed write, or the admission of the first pending message: the close
    /// period counts from here. `None` when nothing is pending.
    clock: Option<Instant>,
    closed: Option<CloseReason>,
    /// An undeclaration left its wait for the Control lane since the last batch was begun.
    unparked: bool,
    /// Nothing is admitted any more, and what was handed over is all with the task.
    intake_closed: bool,
    torn_down: bool,
}

impl SenderTask {
    pub(super) fn new(sender: Arc<Sender>, priorities: &[TransportPriorityTx]) -> Self {
        let lanes = if sender.conf.is_qos { Priority::NUM } else { 1 };
        let batch = WBatch::new(sender.conf.batch);
        Self {
            sender,
            priorities: priorities.to_vec(),
            unclassified: LinkedList::new(),
            lanes: (0..lanes).map(|_| Lane::default()).collect(),
            key_uses: BTreeMap::new(),
            parked: BTreeMap::new(),
            parked_ages: BTreeSet::new(),
            early: BTreeSet::new(),
            taken: 0,
            lost: HashSet::new(),
            batch: Some(batch),
            filling: false,
            flight: Vec::new(),
            clock: None,
            unparked: false,
            closed: None,
            intake_closed: false,
            torn_down: false,
        }
    }

    /// One bounded amount of work: sorts at most [`QUANTUM`] handed-over entries, examines at
    /// most [`QUANTUM`] entries for their age, takes at most [`QUANTUM`] entries for one batch
    /// (or out of its way, when they have expired).
    pub(crate) fn step(&mut self, now: Instant) -> Step {
        if let Some(reason) = self.closed {
            return Step::Close(reason);
        }
        if let Some(reason) = self.sender.close_requested() {
            return self.close(reason);
        }
        if self.filling {
            self.filling = false;
            self.sender.set_filling(None);
        }
        if self.unclassified.is_empty() {
            self.unclassified = self.sender.take_intake();
        }
        for _ in 0..QUANTUM {
            let Some(item) = self.unclassified.pop_front() else {
                break;
            };
            if let Err(reason) = self.classify(item, now) {
                return self.close(reason);
            }
        }
        if let Err(reason) = self.sweep(now) {
            return self.close(reason);
        }
        if self
            .oldest_control()
            .is_some_and(|admitted| admitted + self.sender.conf.control_max_age <= now)
        {
            return self.close(CloseReason::ControlAge);
        }
        if !self.pending() {
            self.clock = None;
        }
        if self
            .clock
            .is_some_and(|clock| clock + self.sender.conf.wait_before_close <= now)
        {
            return self.close(CloseReason::NoProgress);
        }
        if let Some((until, fill)) = self.fill_until(now) {
            // What is handed over from here on for this queue and those below it waits for
            // the timer with what is queued, until it fills the batch.
            self.filling = true;
            self.sender.set_filling(Some(fill));
            let deadline = self
                .deadline()
                .map_or(until, |deadline| deadline.min(until));
            return Step::Idle(Some(deadline));
        }
        let Some(mut batch) = self.batch.take() else {
            // The link is writing. What was handed over is sorted meanwhile, so that its
            // ages are watched.
            if !self.unclassified.is_empty() {
                return Step::Again;
            }
            return Step::Idle(self.deadline());
        };
        batch.clear();
        self.unparked = false;
        let built = match self.build(&mut batch, now) {
            Ok(built) => built,
            Err(reason) => {
                self.batch = Some(batch);
                return self.close(reason);
            }
        };
        debug_assert_eq!(built.first.is_none(), batch.is_empty());
        if let Some(first) = built.first {
            // The batch counts for the priority that it begins with on the link. That is not
            // always the highest priority that had something queued: what was first in the
            // queues may have been discarded while the batch was built.
            self.lanes[first].begun.push(now);
            return Step::Write(batch);
        }
        self.batch = Some(batch);
        // What was given up while the batch was built may have been the last use of a key
        // expression id: its undeclaration is in the Control lane now, behind the place where
        // the batch was begun, and is written in the next step, not at the next message.
        if built.more || self.unparked || !self.unclassified.is_empty() {
            return Step::Again;
        }
        if !self.pending() {
            self.clock = None;
            if self.sender.is_sealed() {
                // Nothing can have been handed over after the seal: look once more.
                self.unclassified = self.sender.take_intake();
                if self.unclassified.is_empty() {
                    return Step::Flushed;
                }
                return Step::Again;
            }
        }
        Step::Idle(self.deadline())
    }

    /// The instant until which the batch that this step would begin waits for more messages:
    /// when batching is enabled, the link is free, [`FILL_AFTER`] batches that began with the
    /// priority this one would begin with were begun within the last `batching.time_limit`,
    /// and what is queued is less than one batch and less than a step takes. The oldest of
    /// those batches was begun one time limit before that instant: no message waits longer,
    /// and none waits for the messages of a lower priority. Nothing waits once the sender is
    /// sealed, or while a message is being written in fragments. With the instant, the queue
    /// of that priority and what the batch still has room for.
    fn fill_until(&self, now: Instant) -> Option<(Instant, Fill)> {
        let limit = self.sender.conf.batching?;
        if self.batch.is_none() || !self.unclassified.is_empty() || self.sender.is_sealed() {
            return None;
        }
        let (mut until, mut entries, mut bytes) = (None, 0, 0);
        for (queue, lane) in self.lanes.iter().enumerate() {
            if lane.emitting.is_some() {
                return None;
            }
            if lane.queue.is_empty() {
                continue;
            }
            if until.is_none() {
                let oldest = lane.begun.oldest().filter(|oldest| *oldest + limit > now)?;
                until = Some((oldest + limit, queue));
            }
            entries += lane.queue.len();
            if entries >= QUANTUM {
                return None;
            }
            bytes += lane
                .queue
                .iter()
                .map(|entry| entry.bytes.len() - entry.skip)
                .sum::<usize>();
        }
        let mtu = self.sender.conf.batch.mtu as usize;
        let (until, queue) = until.filter(|_| bytes < mtu)?;
        let fill = Fill {
            queue,
            entries: QUANTUM - entries,
            bytes: mtu - bytes,
        };
        Some((until, fill))
    }

    /// The batch given by the last [`Step::Write`] has been written.
    pub(crate) fn written(&mut self, batch: WBatch, now: Instant) {
        self.batch = Some(batch);
        for entry in std::mem::take(&mut self.flight) {
            self.sender.counters.sent.fetch_add(1, Ordering::Relaxed);
            self.finish(entry);
        }
        if self.closed.is_none() {
            self.clock = self.pending().then_some(now);
        }
    }

    /// The link has taken a part of the batch that it is writing: it advances, however slowly,
    /// and the close period counts from that moment.
    pub(crate) fn progressed(&mut self, at: Instant) {
        if self.batch.is_none() && self.clock.is_some_and(|clock| clock < at) {
            self.clock = Some(at);
        }
    }

    /// Forced close: discards everything, reports the queries that were not started, and gives
    /// every reservation back, the minimum reserve of the link included.
    pub(crate) fn abort(mut self) {
        self.teardown(usize::MAX);
    }

    /// [`SenderTask::abort`] for the task of the sender: a bounded number of entries at a
    /// time, and the worker is given back to the other links in between. Nothing is admitted
    /// from the first moment on.
    pub(crate) async fn abort_in_steps(mut self) {
        while !self.teardown(QUANTUM) {
            tokio::task::yield_now().await;
        }
    }

    /// True while something handed over has not been written.
    pub(crate) fn pending(&self) -> bool {
        self.batch.is_none()
            || !self.unclassified.is_empty()
            || !self.parked.is_empty()
            || self
                .lanes
                .iter()
                .any(|lane| lane.emitting.is_some() || !lane.queue.is_empty())
    }

    /// The messages that the task holds, whatever their state.
    #[cfg(test)]
    pub(crate) fn nodes(&self) -> usize {
        self.unclassified.len()
            + self.parked.len()
            + self.flight.len()
            + self
                .lanes
                .iter()
                .map(|lane| lane.queue.len() + lane.emitting.is_some() as usize)
                .sum::<usize>()
    }

    /// The decision to close. Nothing is admitted from here on; what the sender holds is
    /// discarded when its task ends ([`SenderTask::abort_in_steps`]), not in this step.
    fn close(&mut self, reason: CloseReason) -> Step {
        self.closed = Some(reason);
        self.close_intake();
        Step::Close(reason)
    }

    fn close_intake(&mut self) {
        if !self.intake_closed {
            self.intake_closed = true;
            let mut rest = self.sender.close_intake();
            self.unclassified.append(&mut rest);
        }
    }

    fn priority_of(&self, lane: usize) -> Priority {
        if self.sender.conf.is_qos {
            Priority::try_from(lane as u8).unwrap_or(Priority::DEFAULT)
        } else {
            Priority::DEFAULT
        }
    }

    // -- intake --------------------------------------------------------------------------

    fn classify(&mut self, item: Item, now: Instant) -> Result<(), CloseReason> {
        let mut entry = match item {
            Item::ReplyLost(rid, key, lane) => {
                self.sender.loss_record_consumed();
                // The error reply takes the place that the refused reply would have had: in
                // front of the final of the query, which comes behind.
                let announced = Self::announce(
                    &self.sender,
                    &mut self.lost,
                    (rid, key.as_deref()),
                    lane,
                    now,
                    true,
                );
                // The record came with room in the reserve for the query in `lost` and for its
                // key. The key is in the error reply now, which has its own room.
                self.sender.release(&Charge {
                    kind: PoolKind::Reserve,
                    bytes: loss_charge(&key) - LOSS_CHARGE,
                });
                drop(key);
                if let Some(mut marker) = announced? {
                    marker.seq = self.next_seq();
                    self.push_back(marker);
                    // The error reply is work like any other: a link that does not take it
                    // is closed after the close period.
                    if self.clock.is_none() {
                        self.clock = Some(now);
                    }
                }
                return Ok(());
            }
            Item::Entry(entry) => entry,
        };
        entry.seq = self.next_seq();
        if self.clock.is_none() {
            self.clock = Some(entry.admitted);
        }
        if let (Class::Request, Some(expiry)) = (entry.class, entry.expiry) {
            if expiry < entry.admitted + self.sender.conf.max_age {
                self.early.insert((expiry, entry.seq, entry.lane));
            }
        }
        if let Some(id) = entry.key_use {
            *self.key_uses.entry(id).or_insert(0) += 1;
        }
        if entry
            .declares_key
            .is_some_and(|id| self.parked.contains_key(&id))
        {
            // The retirement of this id still waits for its uses: neither order of emission
            // would be right.
            self.push_back(entry);
            return Err(CloseReason::KeyIdReuse);
        }
        if let Some(id) = entry.undeclares_key {
            if self.key_uses.get(&id).is_some_and(|uses| *uses > 0)
                && !self.parked.contains_key(&id)
            {
                self.parked_ages.insert((entry.admitted, id));
                self.parked.insert(id, entry);
                return Ok(());
            }
        }
        self.push_back(entry);
        Ok(())
    }

    fn push_back(&mut self, entry: Box<Entry>) {
        self.lanes[entry.lane].queue.push_back(entry);
    }

    fn next_seq(&mut self) -> u64 {
        self.taken += 1;
        self.taken
    }

    /// A query leaves the queue of its lane: it is started, or discarded.
    fn leaves(&mut self, entry: &Entry) {
        if let (Class::Request, Some(expiry)) = (entry.class, entry.expiry) {
            self.early.remove(&(expiry, entry.seq, entry.lane));
        }
    }

    /// A reply of this query, with this key expression, is dropped. Gives the error reply that
    /// says so, for the place of the dropped reply, unless the query already has one in front
    /// of its final. `charged`: the room of the query in `lost` is taken already.
    fn announce(
        sender: &Sender,
        lost: &mut HashSet<RequestId>,
        (rid, key): (RequestId, Option<&str>),
        lane: usize,
        now: Instant,
        charged: bool,
    ) -> Result<Option<Box<Entry>>, CloseReason> {
        let known = lost.contains(&rid);
        let room = !known
            && lost.len() < LOSS_CAPACITY
            && (charged || sender.reserve_take(LOSS_CHARGE).is_some());
        if !room {
            if charged {
                sender.release(&Charge {
                    kind: PoolKind::Reserve,
                    bytes: LOSS_CHARGE,
                });
            }
            return if known {
                Ok(None)
            } else {
                Err(CloseReason::ReserveOverflow)
            };
        }
        lost.insert(rid);
        Self::marker(sender, rid, key, lane, now).map(Some)
    }

    /// The error reply that says, in front of the final of a query, that replies were dropped.
    /// It carries the key expression of the first of them, as a router writes the key of a
    /// reply that it forwards: whoever lets the replies of this query pass (a namespace, the
    /// access control) lets this one pass.
    fn marker(
        sender: &Sender,
        rid: RequestId,
        key: Option<&str>,
        lane: usize,
        now: Instant,
    ) -> Result<Box<Entry>, CloseReason> {
        /// What the error reply takes besides its key, at most.
        const MARKER_LEN: usize = 64;
        /// What making it takes besides a copy of its key, for as long as it is encoded.
        const MARKER_SCRATCH: usize = 256;

        let priority = if sender.conf.is_qos {
            Priority::try_from(lane as u8).unwrap_or(Priority::DEFAULT)
        } else {
            Priority::DEFAULT
        };
        // The room first: for the entry, and for the message that the codec encodes it from.
        let key_len = key.map_or(0, str::len);
        let mut charge = sender
            .reserve_take(ENTRY_CHARGE + MARKER_LEN + key_len + MARKER_SCRATCH + key_len)
            .ok_or(CloseReason::ReserveOverflow)?;
        let msg = NetworkMessage {
            body: NetworkBody::Response(Response {
                rid,
                wire_expr: match key {
                    Some(key) => WireExpr::empty().with_suffix(key).to_owned(),
                    None => WireExpr::empty(),
                },
                payload: ResponseBody::Err(zenoh::Err {
                    encoding: Encoding::default(),
                    ext_sinfo: None,
                    #[cfg(feature = "shared-memory")]
                    ext_shm: None,
                    ext_unknown: vec![],
                    payload: ZBuf::from(REPLIES_DROPPED.as_bytes().to_vec()),
                }),
                ext_qos: ext::QoSType::new(priority, CongestionControl::Block, false),
                ext_tstamp: None,
                ext_respid: None,
                ext_ts_stack: None,
            }),
            reliability: Reliability::Reliable,
        };
        let len = encoded_len(msg.as_ref());
        let mut bytes = Vec::with_capacity(len);
        let _ = Zenoh080::new().write(&mut (&mut bytes).writer(), msg.as_ref());
        drop(msg);
        // What was taken for the making goes back.
        let kept = (len + ENTRY_CHARGE).min(charge.bytes);
        sender.release(&Charge {
            kind: PoolKind::Reserve,
            bytes: charge.bytes - kept,
        });
        charge.bytes = kept;
        sender.count_entry(lane, len);
        Ok(Box::new(Entry {
            bytes,
            skip: 0,
            seq: 0,
            queued_len: len,
            lane,
            reliability: Reliability::Reliable,
            class: Class::Reserve,
            block_first: false,
            rid: Some(rid),
            is_final: false,
            key_use: None,
            declares_key: None,
            undeclares_key: None,
            admitted: now,
            expiry: None,
            request: None,
            charge,
        }))
    }

    // -- ages ----------------------------------------------------------------------------

    /// Discards the publications, queries and replies that have not started `max_age` after
    /// their admission. They leave their queue here, wherever they stand in it: what is behind
    /// a message that does not expire (a final that waits for the fragments of a large message
    /// in front of it) is freed like the rest, when its charge is given back.
    fn sweep(&mut self, now: Instant) -> Result<(), CloseReason> {
        let max_age = self.sender.conf.max_age;
        let mut budget = QUANTUM;
        // The queries whose routing branch has ended: they are given up at that moment, not
        // at their age limit, wherever they stand in their queue.
        while budget > 0 {
            let Some(&(expiry, seq, l)) = self.early.first() else {
                break;
            };
            if expiry > now {
                break;
            }
            self.early.pop_first();
            budget -= 1;
            // The entries that were not examined for their age are in the order of `seq`.
            let lane = &mut self.lanes[l];
            let (mut low, mut high) = (lane.swept.min(lane.queue.len()), lane.queue.len());
            while low < high {
                let middle = low + (high - low) / 2;
                if lane.queue[middle].seq < seq {
                    low = middle + 1;
                } else {
                    high = middle;
                }
            }
            if lane.queue.get(low).is_some_and(|entry| entry.seq == seq) {
                budget = budget.saturating_sub(moved(&lane.queue, low));
                if let Some(entry) = lane.queue.remove(low) {
                    trim(&mut lane.queue);
                    self.sender.counters.expired.fetch_add(1, Ordering::Relaxed);
                    self.discard(entry, UndeliveredReason::Expired, 0, now)?;
                }
            }
        }
        for l in 0..self.lanes.len() {
            while budget > 0 {
                let lane = &mut self.lanes[l];
                let Some(entry) = lane.queue.get(lane.swept) else {
                    break;
                };
                if entry.class == Class::Reserve {
                    // It stays, however old.
                    budget -= 1;
                    lane.swept += 1;
                    continue;
                }
                if entry.admitted + max_age > now {
                    break;
                }
                // As much is moved again when an error reply takes the place of a reply.
                let at = lane.swept;
                budget = budget.saturating_sub(1 + 2 * moved(&lane.queue, at));
                let Some(entry) = lane.queue.remove(at) else {
                    break;
                };
                trim(&mut lane.queue);
                self.sender.counters.expired.fetch_add(1, Ordering::Relaxed);
                self.discard(entry, UndeliveredReason::Expired, at, now)?;
            }
        }
        Ok(())
    }

    /// The admission of the oldest control message that has not started: the head of the
    /// Control lane, or a parked undeclaration.
    fn oldest_control(&self) -> Option<Instant> {
        let parked = self.parked_ages.first().map(|(admitted, _)| *admitted);
        let head = self
            .sender
            .conf
            .is_qos
            .then(|| {
                self.lanes[Priority::Control as usize]
                    .queue
                    .front()
                    .filter(|entry| entry.class == Class::Reserve)
                    .map(|entry| entry.admitted)
            })
            .flatten();
        match (parked, head) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// The earliest instant at which time alone gives the task something to do.
    fn deadline(&self) -> Option<Instant> {
        let conf = &self.sender.conf;
        // The first entry of each queue that was not examined: one that does not expire is
        // passed by the next step, at once.
        let ages = self
            .lanes
            .iter()
            .filter_map(|lane| lane.queue.get(lane.swept))
            .map(|entry| match entry.class {
                Class::Reserve => entry.admitted,
                _ => entry.admitted + conf.max_age,
            });
        let branch_end = self.early.first().map(|(expiry, _, _)| *expiry);
        let control = self
            .oldest_control()
            .map(|admitted| admitted + conf.control_max_age);
        let close = self.clock.map(|clock| clock + conf.wait_before_close);
        ages.chain(branch_end).chain(control).chain(close).min()
    }

    // -- emission ------------------------------------------------------------------------

    /// Fills the batch: from the highest priority downwards, whole messages as frames while
    /// they fit; a message longer than a batch as fragments, one batch each. Takes at most
    /// [`QUANTUM`] entries, those that it discards for their age included, and says when it
    /// stopped there with more in the queues. Says which queue the first frame or fragment of
    /// the batch came from: an entry that it discards is not in the batch.
    fn build(&mut self, batch: &mut WBatch, now: Instant) -> Result<Built, CloseReason> {
        let mut frame: Option<(usize, Reliability)> = None;
        let mut first = None;
        let mut budget = QUANTUM;
        'lanes: for l in 0..self.lanes.len() {
            loop {
                if self.lanes[l].emitting.is_some() {
                    if batch.is_empty() {
                        self.write_fragment(l, batch);
                        if !batch.is_empty() {
                            first = Some(l);
                        }
                    }
                    break 'lanes;
                }
                if budget == 0 {
                    if self.lanes[l].queue.is_empty() {
                        break;
                    }
                    return Ok(Built { first, more: true });
                }
                let Some((mut entry, swept)) = self.pop(l) else {
                    break;
                };
                budget -= 1;
                if entry.expiry.is_some_and(|expiry| expiry <= now) {
                    // Not started in time. For a query this is the last moment at which it
                    // can still be held back: afterwards it may execute.
                    self.sender.counters.expired.fetch_add(1, Ordering::Relaxed);
                    self.discard(entry, UndeliveredReason::Expired, 0, now)?;
                    continue;
                }
                forward_remaining_lifetime(&mut entry, now, self.sender.conf.default_query_timeout);
                let new_frame = frame != Some((l, entry.reliability));
                // A query starts with the table of unstarted queries locked: whoever stops
                // the queries of this transport either finds it there or finds it started.
                let token = entry.request.as_ref().map(|meta| meta.token);
                let mut start = match token {
                    Some(token) => self
                        .sender
                        .start_request(token, || self.write_frame(batch, &entry, new_frame)),
                    None if self.write_frame(batch, &entry, new_frame) => Start::Started,
                    None => Start::NoRoom,
                };
                if start == Start::NoRoom && batch.is_empty() {
                    // Longer than a batch: it starts with its first fragment.
                    start = match token {
                        Some(token) => self.sender.start_request(token, || true),
                        None => Start::Started,
                    };
                    if start == Start::Started {
                        self.leaves(&entry);
                        let len = entry.bytes.len();
                        let offset = entry.skip;
                        let bytes = ZBuf::from(std::mem::take(&mut entry.bytes));
                        self.lanes[l].emitting = Some(Emission {
                            entry,
                            bytes,
                            len,
                            offset,
                        });
                        continue;
                    }
                }
                match start {
                    Start::Started => {
                        frame = Some((l, entry.reliability));
                        first.get_or_insert(l);
                        self.leaves(&entry);
                        self.flight.push(entry);
                        continue;
                    }
                    Start::Stopped => {
                        // Reported by whoever stopped the queries.
                        self.sender
                            .counters
                            .discarded_at_close
                            .fetch_add(1, Ordering::Relaxed);
                        self.discard(entry, UndeliveredReason::NotDelivered, 0, now)?;
                        continue;
                    }
                    Start::Over => {
                        // The one who asked has its final: what this query would bring back
                        // would be dropped.
                        self.sender.counters.expired.fetch_add(1, Ordering::Relaxed);
                        self.discard(entry, UndeliveredReason::Expired, 0, now)?;
                        continue;
                    }
                    Start::NoRoom => {}
                }
                // It goes into the next batch. Nothing of a lower priority overtakes it.
                let lane = &mut self.lanes[l];
                lane.queue.push_front(entry);
                lane.swept += swept as usize;
                break 'lanes;
            }
        }
        Ok(Built { first, more: false })
    }

    /// The next entry of a lane, and whether it had been examined for its age.
    fn pop(&mut self, l: usize) -> Option<(Box<Entry>, bool)> {
        let lane = &mut self.lanes[l];
        let entry = lane.queue.pop_front()?;
        let swept = lane.swept > 0;
        lane.swept -= swept as usize;
        trim(&mut lane.queue);
        Some((entry, swept))
    }

    fn write_frame(&self, batch: &mut WBatch, entry: &Entry, new_frame: bool) -> bool {
        let channels = &self.priorities[entry.lane];
        let channel = match entry.reliability {
            Reliability::Reliable => &channels.reliable,
            Reliability::BestEffort => &channels.best_effort,
        };
        // This task is the only user of the sequence numbers of its transport.
        let mut channel = channel.lock().unwrap();
        let mut writer = batch.buffer.writer();
        let mark = writer.mark();
        let mut taken = None;
        if new_frame {
            let sn = channel.sn.get();
            taken = Some(sn);
            let header = FrameHeader {
                reliability: entry.reliability,
                sn,
                ext_qos: frame::ext::QoSType::new(self.priority_of(entry.lane)),
            };
            if Zenoh080::new().write(&mut writer, &header).is_err() {
                writer.rewind(mark);
                let _ = channel.sn.set(sn);
                return false;
            }
        }
        if writer.write_exact(&entry.bytes[entry.skip..]).is_err() {
            writer.rewind(mark);
            if let Some(sn) = taken {
                let _ = channel.sn.set(sn);
            }
            return false;
        }
        #[cfg(feature = "stats")]
        if new_frame {
            batch.stats.t_msgs += 1;
        }
        true
    }

    /// Writes the next fragment of the message in emission of a lane into an empty batch.
    fn write_fragment(&mut self, l: usize, batch: &mut WBatch) {
        let priority = self.priority_of(l);
        let Some(emission) = self.lanes[l].emitting.as_mut() else {
            return;
        };
        let channels = &self.priorities[l];
        let channel = match emission.entry.reliability {
            Reliability::Reliable => &channels.reliable,
            Reliability::BestEffort => &channels.best_effort,
        };
        let mut channel = channel.lock().unwrap();
        let sn = channel.sn.get();
        let mut header = FragmentHeader {
            reliability: emission.entry.reliability,
            more: true,
            sn,
            ext_qos: frame::ext::QoSType::new(priority),
            ext_first: (emission.offset == emission.entry.skip).then(fragment::ext::First::new),
            ext_drop: None,
        };
        let mut reader = emission.bytes.reader();
        let _ = reader.skip(emission.offset);
        let before = reader.remaining();
        if batch.encode((&mut reader, &mut header)).is_ok() {
            emission.offset += before - reader.remaining();
        } else {
            // An empty batch always takes a fragment: this cannot happen. The sequence number
            // was not used; the message is given up rather than sent in a wrong shape.
            let _ = channel.sn.set(sn);
            tracing::error!("hand-over sender: a fragment did not fit an empty batch");
            emission.offset = emission.len;
        }
        drop(channel);
        if emission.offset >= emission.len {
            if let Some(emission) = self.lanes[l].emitting.take() {
                self.flight.push(emission.entry);
            }
        }
    }

    // -- endings -------------------------------------------------------------------------

    /// An entry has been written, or discarded: gives back what it holds.
    fn finish(&mut self, entry: Box<Entry>) {
        self.sender.forget(&entry);
        if let Some(id) = entry.key_use {
            self.release_key(id);
        }
        if entry.is_final && entry.rid.is_some_and(|rid| self.lost.remove(&rid)) {
            if self.lost.capacity() > MIN_CAPACITY && self.lost.len() < self.lost.capacity() / 4 {
                self.lost.shrink_to((self.lost.len() * 2).max(MIN_CAPACITY));
            }
            // The query is over: a later one with its id starts from nothing.
            self.sender.release(&Charge {
                kind: PoolKind::Reserve,
                bytes: LOSS_CHARGE,
            });
        }
    }

    /// One use less of a key expression id. After the last one its undeclaration, if it
    /// waited, goes to the head of the Control lane.
    fn release_key(&mut self, id: ExprId) {
        let Some(uses) = self.key_uses.get_mut(&id) else {
            return;
        };
        *uses -= 1;
        if *uses > 0 {
            return;
        }
        self.key_uses.remove(&id);
        if let Some(entry) = self.parked.remove(&id) {
            self.parked_ages.remove(&(entry.admitted, id));
            let lane = &mut self.lanes[entry.lane];
            lane.swept += 1;
            lane.queue.push_front(entry);
            self.unparked = true;
        }
    }

    /// Discards an entry that has not started, with its outcome. `at`: where the entry stood
    /// in the queue of its lane, among the entries that were examined for their age.
    fn discard(
        &mut self,
        mut entry: Box<Entry>,
        reason: UndeliveredReason,
        at: usize,
        now: Instant,
    ) -> Result<(), CloseReason> {
        let mut result = Ok(());
        self.leaves(&entry);
        match (entry.class, entry.rid) {
            (Class::Request, _) => {
                if let Some(meta) = entry.request.take() {
                    self.sender.give_up_request(meta.token, reason);
                }
            }
            (Class::Reply, Some(rid)) if reason == UndeliveredReason::Expired => {
                self.sender
                    .counters
                    .replies_lost
                    .fetch_add(1, Ordering::Relaxed);
                // The key is read where it stands, in the bytes of the reply: the reply is
                // freed when its error reply is made.
                let key = encoded_reply_key(&entry.bytes[entry.skip..]);
                let l = entry.lane;
                let query = (rid, key);
                match Self::announce(&self.sender, &mut self.lost, query, l, now, false) {
                    // In the place of the reply: in front of the final of the query, which
                    // may be queued already.
                    Ok(Some(mut marker)) => {
                        marker.seq = entry.seq;
                        let lane = &mut self.lanes[l];
                        lane.queue.insert(at, marker);
                        lane.swept += 1;
                    }
                    Ok(None) => {}
                    Err(reason) => result = Err(reason),
                }
            }
            _ => {}
        }
        self.finish(entry);
        result
    }

    /// Ends the sender: nothing is admitted any more; what was not started is discarded (the
    /// queries are reported); every reservation is given back. Discards at most `budget`
    /// entries in one call: `false` when more is left for the next call. Ends once.
    ///
    /// Between two calls another sender may take what this one has given back to the budgets.
    /// So an entry leaves every queue and table that has a place for it, and the room of that
    /// place is given back, before its charge is: at the end of each call the sender holds no
    /// more than what is still charged. Nothing that grew with the traffic is left to be
    /// destroyed in the last call.
    fn teardown(&mut self, mut budget: usize) -> bool {
        if self.torn_down {
            return true;
        }
        self.close_intake();
        while let Some(item) = self.unclassified.pop_front() {
            match item {
                // Not sorted: it has no place in a queue or a table of the task yet.
                Item::Entry(entry) => self.discard_at_close(entry, false),
                Item::ReplyLost(_, key, _) => {
                    self.sender.loss_record_consumed();
                    self.sender.release(&Charge {
                        kind: PoolKind::Reserve,
                        bytes: loss_charge(&key),
                    });
                }
            }
            budget -= 1;
            if budget == 0 {
                return false;
            }
        }
        for l in 0..self.lanes.len() {
            if let Some(emission) = self.lanes[l].emitting.take() {
                // Started: it may have been received in part; it is not reported as unsent.
                self.forget_at_close(&emission.entry);
            }
            self.lanes[l].swept = 0;
            while let Some(entry) = self.lanes[l].queue.pop_front() {
                // The queue gives back the room of the entry before the entry its charge.
                trim(&mut self.lanes[l].queue);
                self.discard_at_close(entry, true);
                budget -= 1;
                if budget == 0 {
                    return false;
                }
            }
        }
        while let Some((_, id)) = self.parked_ages.pop_first() {
            if let Some(entry) = self.parked.remove(&id) {
                self.discard_at_close(entry, true);
            }
            budget -= 1;
            if budget == 0 {
                return false;
            }
        }
        // At most `QUANTUM` of them: what one batch takes.
        for entry in std::mem::take(&mut self.flight) {
            // In a batch that was given to the link: not reported as unsent.
            self.forget_at_close(&entry);
        }
        // At most `LOSS_CAPACITY` of them, in a table that is as large.
        self.sender.release(&Charge {
            kind: PoolKind::Reserve,
            bytes: self.lost.len() * LOSS_CHARGE,
        });
        self.lost = HashSet::new();
        // Every entry took its place out of them as it went.
        debug_assert!(self.parked.is_empty() && self.early.is_empty());
        debug_assert!(self.key_uses.is_empty());
        self.torn_down = true;
        self.sender.release_minimum();
        self.sender.wake.notify_one();
        self.sender.completion_wake.notify_one();
        true
    }

    /// Discards an entry that was not started when the sender ends; a query is reported.
    /// `sorted`: the task had taken it into its queues and tables.
    fn discard_at_close(&mut self, mut entry: Box<Entry>, sorted: bool) {
        self.sender
            .counters
            .discarded_at_close
            .fetch_add(1, Ordering::Relaxed);
        if let Some(meta) = entry.request.take() {
            self.sender
                .give_up_request(meta.token, UndeliveredReason::NotDelivered);
        }
        if sorted {
            self.forget_at_close(&entry);
        } else {
            self.sender.forget(&entry);
        }
    }

    /// Gives back what an entry holds when the sender ends: first its place among the queries
    /// whose branch ends early and among the uses of its key expression id, then its charge.
    /// No undeclaration is let go for a last use: it is discarded where it waits.
    fn forget_at_close(&mut self, entry: &Entry) {
        self.leaves(entry);
        if let Some(id) = entry.key_use {
            if let Some(uses) = self.key_uses.get_mut(&id) {
                *uses -= 1;
                if *uses == 0 {
                    self.key_uses.remove(&id);
                }
            }
        }
        self.sender.forget(entry);
    }
}

impl Drop for SenderTask {
    fn drop(&mut self) {
        self.teardown(usize::MAX);
    }
}

/// The key expression of an encoded reply, when it is written in full: what
/// [`reply_key`](super::reply_key) gives for the reply before it is encoded. It is read where it stands, without a copy.
fn encoded_reply_key(bytes: &[u8]) -> Option<&str> {
    use zenoh_protocol::{
        common::imsg,
        network::{id, response::flag},
    };

    let mut reader = bytes.reader();
    let codec = Zenoh080::new();
    let header: u8 = codec.read(&mut reader).ok()?;
    if imsg::mid(header) != id::RESPONSE || !imsg::has_flag(header, flag::N) {
        return None;
    }
    let _rid: RequestId = codec.read(&mut reader).ok()?;
    // The key expression as the codec reads it: its scope, then its suffix with its length.
    let scope: ExprId = Zenoh080Bounded::<ExprId>::new().read(&mut reader).ok()?;
    let len: usize = Zenoh080Bounded::<ExprLen>::new().read(&mut reader).ok()?;
    let suffix = std::str::from_utf8(reader.get(..len)?).ok()?;
    (scope == 0 && !suffix.is_empty()).then_some(suffix)
}

/// The timeout that a query carries when it is started at `now`: what is left of its routing
/// branch, in whole milliseconds, rounded up.
///
/// + A query that came with a timeout never carries a longer one, and carries the one it came
///   with while less than a millisecond of its branch is used up.
/// + A query that came without a timeout has the default one of this node, from the moment
///   routing made its branch. It is sent without a timeout, as it came, while less than a
///   millisecond of that is used up: the next node then gives it its own default. From then
///   on it carries what is left, like any other.
pub(super) fn remaining_lifetime(
    came_with: Option<Duration>,
    branch_end: Instant,
    now: Instant,
    default_timeout: Duration,
) -> Option<Duration> {
    let left = branch_end.saturating_duration_since(now);
    let left = Duration::from_millis(left.as_nanos().div_ceil(1_000_000) as u64);
    match came_with {
        Some(timeout) => Some(timeout.min(left)),
        None => (left < default_timeout).then_some(left),
    }
}

/// A query forwards the lifetime that its routing branch has left when it is started. When
/// that is not the timeout it came with, the timeout is written into its head where the head
/// stands, in front of its unchanged body: the head is not decoded, nothing is asked of the
/// allocator, and the result is byte for byte what the codec writes for the query with that
/// timeout. A head can hold what is many times its length when it is decoded (a full stack of
/// timestamps): the query is charged for none of that, so none of it is made.
pub(super) fn forward_remaining_lifetime(
    entry: &mut Entry,
    now: Instant,
    default_timeout: Duration,
) {
    let Some(meta) = entry.request.as_ref() else {
        return;
    };
    let timeout = remaining_lifetime(meta.timeout, meta.branch_end, now, default_timeout);
    if timeout == meta.timeout {
        return;
    }
    // A timeout is never taken away: a query that came with one keeps one.
    let Some(timeout) = timeout else {
        return;
    };
    let (skip, body_offset) = (entry.skip, meta.body_offset);
    let Some(place) = entry
        .bytes
        .get(skip..body_offset)
        .and_then(TimeoutPlace::find)
    else {
        tracing::error!(
            "hand-over sender: the head of a query is not what the codec writes; sent as it came"
        );
        return;
    };
    // The extension as the codec writes it, with its mark that another one follows.
    let mut room = [0_u8; HEAD_ROOM];
    let mut writer = (&mut room[..]).writer();
    let extension = request::ext::Timeout::new(timeout.as_millis() as u64);
    if Zenoh080::new()
        .write(&mut writer, (&extension, place.more))
        .is_err()
    {
        return;
    }
    let len = HEAD_ROOM - writer.len();
    // The part of the head in front of the timeout moves by the difference of the lengths:
    // into the room in front of the head, or towards the body when the timeout got shorter.
    let Some(start) = (skip + place.len).checked_sub(len) else {
        tracing::error!("hand-over sender: no room for the timeout of a query; sent as it came");
        return;
    };
    if place.len == 0 {
        // A new extension: what stands in front of it says that one follows.
        match place.before {
            Some(before) => entry.bytes[skip + before] |= iext::FLAG_Z,
            None => entry.bytes[skip] |= request::flag::Z,
        }
    }
    entry.bytes.copy_within(skip..skip + place.at, start);
    let at = start + place.at;
    entry.bytes[at..at + len].copy_from_slice(&room[..len]);
    entry.skip = start;
}

/// Where the timeout of an encoded query stands in its head, or where the codec would write
/// one.
struct TimeoutPlace {
    /// From the start of the head.
    at: usize,
    /// The length of the timeout that stands there; 0 when the query has none.
    len: usize,
    /// An extension follows it.
    more: bool,
    /// The extension in front of it, from the start of the head; `None` when it is, or would
    /// be, the first one.
    before: Option<usize>,
}

impl TimeoutPlace {
    /// Reads the head of a query as the codec writes it (`commons/zenoh-codec`,
    /// `network/request.rs`): its header, its id, its key expression, then its extensions in
    /// the order of the codec, each with the mark that another one follows. Only their
    /// lengths are read. `None` when the head is anything else.
    fn find(head: &[u8]) -> Option<Self> {
        use zenoh_protocol::{
            common::imsg,
            network::{id, request::ext},
        };

        /// The value of an integer of variable length, and the position behind it.
        fn integer(head: &[u8], mut at: usize) -> Option<(u64, usize)> {
            let mut value = 0_u64;
            for shift in (0..64).step_by(7) {
                let byte = *head.get(at)?;
                at += 1;
                if shift == 56 {
                    // The ninth byte has eight bits of the value.
                    return Some((value | ((byte as u64) << shift), at));
                }
                value |= ((byte & 0x7f) as u64) << shift;
                if byte & 0x80 == 0 {
                    return Some((value, at));
                }
            }
            None
        }

        let header = *head.first()?;
        if imsg::mid(header) != id::REQUEST {
            return None;
        }
        let (_id, at) = integer(head, 1)?;
        let (_scope, mut at) = integer(head, at)?;
        if imsg::has_flag(header, request::flag::N) {
            let (len, suffix) = integer(head, at)?;
            at = suffix.checked_add(usize::try_from(len).ok()?)?;
        }
        let mut more = imsg::has_flag(header, request::flag::Z);
        let mut before = None;
        loop {
            if !more {
                // It would be the last extension. The head ends where its extensions end.
                return (at == head.len()).then_some(Self {
                    at,
                    len: 0,
                    more: false,
                    before,
                });
            }
            let start = at;
            let extension = *head.get(at)?;
            at += 1;
            match extension & iext::ENC_MASK {
                iext::ENC_UNIT => {}
                iext::ENC_Z64 => at = integer(head, at)?.1,
                iext::ENC_ZBUF => {
                    let (len, body) = integer(head, at)?;
                    at = body.checked_add(usize::try_from(len).ok()?)?;
                }
                _ => return None,
            }
            if at > head.len() {
                return None;
            }
            let id = iext::eid(extension);
            if id == ext::Timeout::ID {
                return Some(Self {
                    at: start,
                    len: at - start,
                    more: imsg::has_flag(extension, iext::FLAG_Z),
                    before,
                });
            }
            if id == ext::NodeId::ID || id == ext::TsStack::ID {
                // The codec writes these behind the timeout.
                return Some(Self {
                    at: start,
                    len: 0,
                    more: true,
                    before,
                });
            }
            if ![
                ext::QoS::ID,
                ext::Timestamp::ID,
                ext::Target::ID,
                ext::Budget::ID,
            ]
            .contains(&id)
            {
                return None;
            }
            before = Some(start);
            more = imsg::has_flag(extension, iext::FLAG_Z);
        }
    }
}
