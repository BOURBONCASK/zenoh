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

//! The owned sender of a selected transport.
//!
//! A thread that routes a message to a selected transport does not wait for the link: it
//! encodes the message into a buffer reserved against the budgets of the link and of the
//! process, hands it over ([`Sender::admit`]) and returns. One task per transport owns
//! everything else ([`SenderTask`]): the order of emission, batches, fragments, sequence
//! numbers, the age of what is queued and the decision to close a link that makes no progress.
//!
//! The task part takes the current instant as an argument and performs no input or output:
//! [`SenderTask::step`] says what to do next, the caller writes the batch and gives it back
//! with [`SenderTask::written`]. The link task drives it with the real clock and the real
//! link; the tests drive it by hand.

use std::{
    any::Any,
    collections::{BTreeMap, LinkedList, VecDeque},
    mem::size_of,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicU8, AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    time::{Duration, Instant},
};

use zenoh_buffers::writer::{DidntWrite, HasWriter, Writer};
use zenoh_codec::{WCodec, Zenoh080};
use zenoh_protocol::{
    core::{ExprId, Priority, Reliability},
    network::{
        DeclareBody, Mapping, NetworkBodyRef, NetworkMessageExt, NetworkMessageRef, RequestId,
    },
};

use crate::common::{batch::BatchConfig, priority::TransportPriorityTx};

mod driver;
mod rules;
mod task;
#[cfg(test)]
mod tests;

pub(crate) use driver::{run, End, Progress, Sink};
pub(crate) use rules::ActivationRefusal;
pub use rules::{Rules, RulesStatus};
pub(crate) use task::{SenderTask, Step};

/// The text of the error reply that ends a query which was not sent.
pub const QUERY_NOT_DELIVERED: &str = "Congestion: query not delivered";
/// The text of the error reply that ends a query which waited too long to be sent.
pub const QUERY_EXPIRED: &str = "Congestion: query expired before transmission";
/// The text of the error reply sent before the final of a query some replies of which were
/// dropped.
pub const REPLIES_DROPPED: &str = "Congestion: replies dropped";

// What the budgets count.
//
// A budget of a link (of a priority, for large messages, the reserve) and the budget of the
// process bound the bytes that a sender asks of the allocator for the messages it has taken:
// their encoded bytes, and everything that it keeps for each of them, from before the first of
// those bytes is asked for until the last is given back. The charges below are what one
// message can keep at most, from the sizes of the types that are kept. What a sender holds
// whatever the traffic is not in the budgets; it is at most [`SENDER_FIXED`] and the batch.

/// The bookkeeping of the allocator for one allocation, as it is counted here.
const ALLOCATION: usize = 16;
const POINTER: usize = size_of::<usize>();

/// What an entry is charged on top of its encoded bytes.
pub(crate) const ENTRY_CHARGE: usize =
    // The entry, and the allocation of its bytes.
    size_of::<Entry>() + 2 * ALLOCATION
    // Its node in the list of what is handed over.
    + size_of::<Item>() + 2 * POINTER + ALLOCATION
    // Its place in the queue of its priority, which keeps the room of four times what it
    // holds at most, and in the batch that carries it.
    + 4 * POINTER + 2 * POINTER;
/// What a hashed table of the sender keeps for one of its entries, in entries. A table is
/// moved to a smaller one when it holds less than a quarter of its room: its buckets are at
/// most 4.6 times its entries, and 6.9 times for the moment of the move, when both tables
/// exist. Only a table that holds a bounded number of entries is hashed (the queries with lost
/// replies, at most [`LOSS_CAPACITY`]): moving one is work that grows with what it holds.
const TABLE: usize = 7;
/// What an ordered table of the sender keeps for one entry of `entry` bytes, at most. The
/// tables that grow with the traffic are ordered ones: an entry is put in and taken out in a
/// time that hardly depends on how many there are, never by moving the others, and the table
/// gives its room back node by node as its entries leave. A node has room for eleven entries
/// and holds five at least; one node in six also holds the pointers to twelve others; each is
/// an allocation. The one node that may hold fewer, the root, is in [`SENDER_FIXED`].
const fn ordered(entry: usize) -> usize {
    let node = 2 * POINTER + 11 * entry + ALLOCATION;
    node / 5 + 12 * POINTER / 30 + 1
}
/// What a message that refers to a key expression id of the sender is charged for the count of
/// the uses of that id.
pub(super) const KEY_CHARGE: usize = ordered(size_of::<(ExprId, u32)>());
/// What an undeclaration is charged for the wait for the last use of its id.
pub(super) const PARK_CHARGE: usize =
    ordered(size_of::<(ExprId, Box<Entry>)>()) + ordered(size_of::<(Instant, ExprId)>());
/// What a query is charged for what it keeps besides its bytes, for its place among the
/// queries whose routing branch ends early, and for its place among those that have not
/// started.
pub(super) const REQUEST_CHARGE: usize = size_of::<RequestMeta>()
    + ALLOCATION
    + ordered(size_of::<(Instant, u64, usize)>())
    + ordered(size_of::<(u64, Waiting)>());
/// What a reply-loss record is charged, from its admission until the final of its query: its
/// node in the list of what is handed over, then its query among those with lost replies.
pub(crate) const LOSS_CHARGE: usize =
    size_of::<Item>() + 2 * POINTER + ALLOCATION + TABLE * (size_of::<RequestId>() + 1);
/// Reply-loss records waiting in the intake, and query ids with lost replies, at most.
pub(crate) const LOSS_CAPACITY: usize = 1024;
/// Queries reported as not sent and not yet taken by the completion task, at most.
pub(crate) const COMPLETION_CAPACITY: usize = 1024;
/// What a sender asks of the allocator at most, whatever the traffic, besides its batch and
/// outside every budget: the reports of unsent queries that wait for routing, and the room
/// that its queues and tables keep when they are empty. Nothing in the sender depends on it:
/// it is the bound that the tests hold the sender to.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) const SENDER_FIXED: usize =
    2 * COMPLETION_CAPACITY * size_of::<Undelivered>() + size_of::<Sender>() + 16 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct HandoverConf {
    pub(crate) batch: BatchConfig,
    pub(crate) is_qos: bool,
    /// The size, in batches, of the queue each priority has on an unselected link: a droppable
    /// message is admitted while its priority holds less than that.
    pub(crate) queue_size: [usize; Priority::NUM],
    /// Budget of each priority for publications, queries and replies.
    pub(crate) data_bytes: usize,
    /// Budget of the link for messages longer than one batch that do not fit their priority.
    pub(crate) large_bytes: usize,
    /// Taken from the process pool at activation: room that no other link can use for control
    /// messages, finals and markers.
    pub(crate) reserve_min_bytes: usize,
    /// What control messages, finals and markers may hold at most.
    pub(crate) reserve_max_bytes: usize,
    /// A publication, a query or a reply that has not started to be sent after this time is
    /// discarded.
    pub(crate) max_age: Duration,
    /// A control message that has not started to be sent after this time closes the transport.
    pub(crate) control_max_age: Duration,
    /// Without a completed write for this time while something is pending, the transport is
    /// closed.
    pub(crate) wait_before_close: Duration,
    /// The lifetime of a query that comes without one.
    pub(crate) default_query_timeout: Duration,
    /// `batching.time_limit` of the transmission queue, when batching is enabled: how long a
    /// batch that is not full may wait for more messages while batches follow each other
    /// closely.
    pub(crate) batching: Option<Duration>,
}

/// The budget shared by all selected links of the process.
#[derive(Debug)]
pub(crate) struct ProcessPool {
    total: usize,
    used: AtomicUsize,
}

impl ProcessPool {
    pub(crate) fn new(total_max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            total: total_max_bytes,
            used: AtomicUsize::new(0),
        })
    }

    /// Bytes reserved at this moment, the minimum of every active link included.
    pub(crate) fn in_use(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub(crate) fn total(&self) -> usize {
        self.total
    }

    fn try_take(&self, bytes: usize) -> bool {
        try_add(&self.used, bytes, self.total)
    }

    fn give(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Adds `bytes` to `counter` unless the sum would exceed `limit`.
fn try_add(counter: &AtomicUsize, bytes: usize, limit: usize) -> bool {
    let mut used = counter.load(Ordering::Acquire);
    loop {
        let Some(sum) = used.checked_add(bytes).filter(|sum| *sum <= limit) else {
            return false;
        };
        match counter.compare_exchange_weak(used, sum, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(now) => used = now,
        }
    }
}

/// Why a message was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The budget of the link for this message is full.
    LinkBudget,
    /// The budget of the process is full.
    ProcessLimit,
    /// The message is larger than any budget of the link.
    TooLarge,
    /// A droppable message found its priority as full as the queue of an unselected link.
    Droppable,
    /// The transport is sealed for an orderly close, or closed.
    Closed,
}

/// Why the sender closes its transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum CloseReason {
    /// No write completed for `wait_before_close` while something was pending.
    NoProgress = 1,
    /// A control message waited longer than `control_max_age`.
    ControlAge = 2,
    /// A control message, a final, a marker or a reply-loss record did not fit the reserve.
    ReserveOverflow = 3,
    /// A key expression id was declared again while its undeclaration waited for queued uses.
    KeyIdReuse = 4,
}

impl CloseReason {
    pub(crate) const ALL: [Self; 4] = [
        Self::NoProgress,
        Self::ControlAge,
        Self::ReserveOverflow,
        Self::KeyIdReuse,
    ];

    fn from_u8(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::NoProgress),
            2 => Some(Self::ControlAge),
            3 => Some(Self::ReserveOverflow),
            4 => Some(Self::KeyIdReuse),
            _ => None,
        }
    }

    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::NoProgress => "no_progress",
            Self::ControlAge => "control_age",
            Self::ReserveOverflow => "reserve_overflow",
            Self::KeyIdReuse => "key_id_reuse",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ActivationError {
    /// The process pool cannot give the link its minimum reserve.
    ReserveUnavailable,
}

/// The routing branch a query belongs to, as far as the transport needs to know it.
#[derive(Clone)]
pub struct RequestLifetime {
    /// The instant at which routing gives the branch up. The query is not started at or after
    /// it.
    pub expiry: Instant,
    /// Identifies the branch to routing when the query is reported as not sent. It is opaque
    /// here, and weak: it keeps nothing alive but its own identity.
    pub branch: Option<Weak<dyn Any + Send + Sync>>,
}

impl RequestLifetime {
    /// The instant `timeout` after `now`: the end of a branch that is made at `now`. A
    /// timeout that no clock can hold (a session may ask for `Duration::MAX`) ends a century
    /// from `now`.
    pub fn end(now: Instant, timeout: Duration) -> Instant {
        const A_CENTURY: Duration = Duration::from_secs(100 * 365 * 24 * 3600);
        now.checked_add(timeout).unwrap_or_else(|| now + A_CENTURY)
    }
}

/// Why a query was not sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UndeliveredReason {
    /// Refused at admission, or discarded unsent when the transport closed.
    NotDelivered,
    /// Not started before `max_age`, or before the end of its routing branch.
    Expired,
}

impl UndeliveredReason {
    /// The text of the error reply that ends the branch.
    pub fn text(&self) -> &'static str {
        match self {
            Self::NotDelivered => QUERY_NOT_DELIVERED,
            Self::Expired => QUERY_EXPIRED,
        }
    }
}

/// A query that was not sent: routing ends its branch with an error reply and a final.
#[derive(Clone)]
pub struct Undelivered {
    pub rid: RequestId,
    pub reason: UndeliveredReason,
    /// The handle given with the query (see [`RequestLifetime::branch`]).
    pub branch: Option<Weak<dyn Any + Send + Sync>>,
}

/// What the sender of a transport holds and has done since its link was added, for the admin
/// space.
#[derive(Debug, Clone, serde::Serialize)]
pub struct HandoverStatus {
    /// Bytes reserved by publications, queries and replies that fit a batch, for each priority.
    pub data_bytes: [usize; Priority::NUM],
    /// Bytes reserved by messages longer than a batch.
    pub large_bytes: usize,
    /// Bytes reserved by declarations, interests, finals and the records of dropped replies.
    pub reserve_bytes: usize,
    /// Messages taken and not yet written.
    pub entries: usize,
    /// Messages written.
    pub sent: usize,
    pub refused_link_budget: usize,
    pub refused_process_limit: usize,
    pub refused_too_large: usize,
    pub refused_droppable: usize,
    pub refused_closed: usize,
    /// Publications, queries and replies dropped because they did not start in time.
    pub expired: usize,
    pub discarded_at_close: usize,
    /// Replies refused or expired; their queries got the error reply that says so.
    pub replies_lost: usize,
    /// Queries refused, expired or discarded, reported to routing.
    pub queries_undelivered: usize,
    /// Reports of unsent queries that did not fit: their branches end by their timeout.
    pub completion_overflow: usize,
}

/// What the budgets of a link hold at this moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Usage {
    /// Per priority.
    pub(crate) data: [usize; Priority::NUM],
    pub(crate) large: usize,
    pub(crate) reserve: usize,
    pub(crate) entries: usize,
}

/// What happened to the messages of a link, by outcome.
#[derive(Debug, Default)]
pub(crate) struct Counters {
    pub(crate) sent: AtomicUsize,
    pub(crate) refused_link_budget: AtomicUsize,
    pub(crate) refused_process_limit: AtomicUsize,
    pub(crate) refused_too_large: AtomicUsize,
    pub(crate) refused_droppable: AtomicUsize,
    pub(crate) refused_closed: AtomicUsize,
    pub(crate) expired: AtomicUsize,
    pub(crate) discarded_at_close: AtomicUsize,
    pub(crate) replies_lost: AtomicUsize,
    pub(crate) queries_undelivered: AtomicUsize,
    pub(crate) completion_overflow: AtomicUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Class {
    /// A publication.
    Data,
    Request,
    Reply,
    /// A control message, a final, a marker: never dropped while the transport is up.
    Reserve,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PoolKind {
    Data(usize),
    Large,
    Reserve,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Charge {
    pub(super) kind: PoolKind,
    pub(super) bytes: usize,
}

/// Room kept in front of an encoded query: when the query is started with another timeout
/// than it came with, the timeout is written into its head, in place, and the part of the
/// head in front of it moves into this room. A timeout takes this much at most.
pub(super) const HEAD_ROOM: usize = 12;

/// What a query needs to be sent with the lifetime that its routing branch has left when it is
/// started.
pub(super) struct RequestMeta {
    /// Where the body of the query starts in the bytes of the entry; its head is in front.
    pub(super) body_offset: usize,
    /// The timeout that the query came with.
    pub(super) timeout: Option<Duration>,
    /// The instant at which routing gives the branch up: with the timeout the query came with,
    /// or with the default one, counted from the moment routing made the branch (from the
    /// admission, for a query that comes without a branch).
    pub(super) branch_end: Instant,
    /// The name of the query among those that have not started ([`Unstarted`]).
    pub(super) token: u64,
}

/// A query that has not started: its request id and the handle of its routing branch.
type Waiting = (RequestId, Option<Weak<dyn Any + Send + Sync>>);

/// The queries that were handed over and have not started.
///
/// A query starts (the batch with its first byte is made), is given up by the sender (refused
/// at the fence, expired, discarded at the close), or is taken by [`Sender::stop_requests`]:
/// each of these happens with this table locked, and exactly one of them happens to a query.
#[derive(Default)]
struct Unstarted {
    /// No query is started any more.
    stopped: bool,
    /// By the name that the sender gave each query ([`RequestMeta::token`]). An ordered
    /// table: the room of a query goes with the query, however it ends, and no query pays
    /// for moving the others.
    waiting: BTreeMap<u64, Waiting>,
}

/// What the task of the sender is told when it is about to start a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Start {
    /// Its first byte is in the batch: from here on it may execute.
    Started,
    /// The batch has no room for it.
    NoRoom,
    /// It was taken by [`Sender::stop_requests`], which reported it: it is not sent.
    Stopped,
    /// Every branch of its query has ended: nobody waits for it, it is not sent.
    Over,
}

pub(super) struct Entry {
    /// The network message, encoded, from `skip` on.
    pub(super) bytes: Vec<u8>,
    /// Where the message starts in `bytes` (see [`HEAD_ROOM`]).
    pub(super) skip: usize,
    /// The place of the entry in the order in which the task took the entries of its lane.
    pub(super) seq: u64,
    /// The length of the encoding at admission: what the entry counts for in the queued bytes
    /// of its priority.
    pub(super) queued_len: usize,
    pub(super) lane: usize,
    pub(super) reliability: Reliability,
    pub(super) class: Class,
    pub(super) block_first: bool,
    /// The id of the query, for a query, a reply and a final.
    pub(super) rid: Option<RequestId>,
    pub(super) is_final: bool,
    /// The key expression id of the sender that the message refers to.
    pub(super) key_use: Option<ExprId>,
    pub(super) declares_key: Option<ExprId>,
    pub(super) undeclares_key: Option<ExprId>,
    pub(super) admitted: Instant,
    /// The entry is discarded if it has not started at this instant.
    pub(super) expiry: Option<Instant>,
    pub(super) request: Option<Box<RequestMeta>>,
    pub(super) charge: Charge,
}

/// The batch that the task lets fill until an instant that it has set its timer to: the queue
/// of its priority, and how many more entries and encoded bytes leave it short of a step's
/// worth and of a full batch.
#[derive(Clone, Copy)]
pub(super) struct Fill {
    pub(super) queue: usize,
    pub(super) entries: usize,
    pub(super) bytes: usize,
}

pub(super) enum Item {
    Entry(Box<Entry>),
    /// A reply of this query was refused at admission: its key expression, when it was
    /// written in full, and the queue of its priority.
    ReplyLost(RequestId, Option<Box<str>>, usize),
}

impl Item {
    /// The queue that the message goes to.
    fn lane(&self) -> usize {
        match self {
            Item::Entry(entry) => entry.lane,
            Item::ReplyLost(_, _, lane) => *lane,
        }
    }

    /// The encoded bytes that the message brings to a batch: what the task counts for it
    /// once it is in a queue. The room that a query keeps in front of its head is not among
    /// them.
    fn len(&self) -> usize {
        match self {
            Item::Entry(entry) => entry.bytes.len() - entry.skip,
            Item::ReplyLost(..) => 0,
        }
    }
}

/// What the record of a refused reply holds of the reserve until the task has seen it. It
/// keeps the key expression of the reply for the error reply that will stand for the dropped
/// replies of the query: an error reply without a key is dropped by a session that has a
/// namespace and denied by the access control, where the replies themselves pass.
pub(super) fn loss_charge(key: &Option<Box<str>>) -> usize {
    LOSS_CHARGE + key.as_ref().map_or(0, |key| key.len() + ALLOCATION)
}

/// The key expression of a reply, when it is written in full and not relative to a declared
/// id: a router forwards every reply that way.
pub(super) fn reply_key<'a>(wire_expr: &'a zenoh_protocol::core::WireExpr<'_>) -> Option<&'a str> {
    (wire_expr.scope == 0 && !wire_expr.suffix.is_empty()).then(|| wire_expr.suffix.as_ref())
}

/// The reserve of a link.
#[derive(Default)]
struct ReserveUse {
    /// What control messages, finals, markers and reply-loss records hold of it.
    used: usize,
    /// The sender has ended: the minimum of the link is not kept for it any more. What is
    /// still held of it (by a message that a producer has prepared and not yet handed over)
    /// stays taken from the process pool until it is given back.
    ended: bool,
}

const OPEN: u8 = 0;
const SEALED: u8 = 1;
const CLOSED: u8 = 2;

struct Intake {
    items: LinkedList<Item>,
    /// The encoded bytes of `items`.
    bytes: usize,
    /// The batch that the task lets fill, if it lets one: a message for its queue or one of
    /// a lower priority that is handed over meanwhile does not wake the task, unless what was
    /// handed over fills the batch or makes a step's worth; a message of a higher priority
    /// does.
    fill: Option<Fill>,
    state: u8,
}

/// A message that has its reservation and its encoding, not yet handed over. Dropped without
/// being handed over, it gives its reservation back.
pub(crate) struct Prepared<'a> {
    sender: &'a Sender,
    item: LinkedList<Item>,
}

impl Drop for Prepared<'_> {
    fn drop(&mut self) {
        for item in std::mem::take(&mut self.item) {
            if let Item::Entry(entry) = item {
                if let Some(meta) = entry.request.as_ref() {
                    // Its branch ends with the transport, or by its timeout.
                    let mut requests = self.sender.requests.lock().unwrap();
                    requests.waiting.remove(&meta.token);
                }
                self.sender.forget(&entry);
            }
        }
    }
}

/// The part of the sender that routing threads use.
pub(crate) struct Sender {
    pub(super) conf: HandoverConf,
    pub(super) pool: Arc<ProcessPool>,
    intake: Mutex<Intake>,
    /// Mirror of the state in `intake`, for the check before any work.
    state: AtomicU8,
    /// A close asked for by a producer (the reserve overflowed).
    close_request: AtomicU8,
    data: [AtomicUsize; Priority::NUM],
    /// Encoded bytes queued per priority: what a droppable message is compared with.
    queued: [AtomicUsize; Priority::NUM],
    large: AtomicUsize,
    /// Held for a few instructions: the part of the reserve above the minimum of the link is
    /// taken from and given back to the process pool together with the change of this value.
    reserve: Mutex<ReserveUse>,
    entries: AtomicUsize,
    block_first: [AtomicBool; Priority::NUM],
    loss_records: AtomicUsize,
    /// Held while reports are taken and given to the handler of the transport, and by
    /// [`Sender::stop_requests`]: a report is with the handler, or it is returned there.
    /// Locked first, before `requests` and `undelivered`.
    delivery: Mutex<()>,
    /// Locked alone, or inside `requests`.
    undelivered: Mutex<VecDeque<Undelivered>>,
    requests: Mutex<Unstarted>,
    /// Mirror of `stopped` in `requests`, for the check before any work.
    requests_stopped: AtomicBool,
    next_request: AtomicU64,
    pub(crate) counters: Counters,
    /// Something was handed over, sealed or closed: the task of the sender has work.
    pub(crate) wake: tokio::sync::Notify,
    /// A query was reported as not sent: the completion task has work.
    pub(crate) completion_wake: tokio::sync::Notify,
    /// The reason that the Close message of an orderly close carries.
    close_message_reason: AtomicU8,
    /// Cancelled when the task of the sender has ended.
    done: tokio_util::sync::CancellationToken,
    created: Instant,
    /// Milliseconds after `created`, plus one, of the last refusal that was logged.
    last_report: std::sync::atomic::AtomicU64,
}

impl Sender {
    /// Creates the sender of a transport and takes the minimum reserve of its link from the
    /// process pool.
    pub(crate) fn activate(
        conf: HandoverConf,
        pool: Arc<ProcessPool>,
        priorities: &[TransportPriorityTx],
    ) -> Result<(Arc<Sender>, SenderTask), ActivationError> {
        if !pool.try_take(conf.reserve_min_bytes) {
            return Err(ActivationError::ReserveUnavailable);
        }
        let sender = Arc::new(Sender {
            conf,
            pool,
            intake: Mutex::new(Intake {
                items: LinkedList::new(),
                bytes: 0,
                fill: None,
                state: OPEN,
            }),
            state: AtomicU8::new(OPEN),
            close_request: AtomicU8::new(0),
            data: Default::default(),
            queued: Default::default(),
            large: AtomicUsize::new(0),
            reserve: Mutex::new(ReserveUse::default()),
            entries: AtomicUsize::new(0),
            block_first: Default::default(),
            loss_records: AtomicUsize::new(0),
            delivery: Mutex::new(()),
            undelivered: Mutex::new(VecDeque::new()),
            requests: Mutex::new(Unstarted::default()),
            requests_stopped: AtomicBool::new(false),
            next_request: AtomicU64::new(0),
            counters: Counters::default(),
            wake: tokio::sync::Notify::new(),
            completion_wake: tokio::sync::Notify::new(),
            close_message_reason: AtomicU8::new(0),
            done: tokio_util::sync::CancellationToken::new(),
            created: Instant::now(),
            last_report: std::sync::atomic::AtomicU64::new(0),
        });
        let task = SenderTask::new(sender.clone(), priorities);
        Ok((sender, task))
    }

    /// Hands a message over. Never waits for the link.
    ///
    /// A refused query is also reported through [`Sender::take_undelivered`]; a refused reply
    /// is recorded and announced before the final of its query.
    pub(crate) fn admit(
        &self,
        msg: NetworkMessageRef,
        lifetime: Option<&RequestLifetime>,
        now: Instant,
    ) -> Result<(), Refusal> {
        let prepared = self.prepare(msg, lifetime, now)?;
        self.commit(prepared)
    }

    /// The first half of [`Sender::admit`]: reserves and encodes.
    pub(crate) fn prepare(
        &self,
        msg: NetworkMessageRef,
        lifetime: Option<&RequestLifetime>,
        now: Instant,
    ) -> Result<Prepared<'_>, Refusal> {
        if self.state.load(Ordering::Acquire) != OPEN {
            return Err(self.refused(Refusal::Closed));
        }
        let lane = if self.conf.is_qos {
            msg.priority() as usize
        } else {
            0
        };
        let (class, rid, is_final) = match msg.body {
            NetworkBodyRef::Push(_) => (Class::Data, None, false),
            NetworkBodyRef::Request(r) => (Class::Request, Some(r.id), false),
            NetworkBodyRef::Response(r) => (Class::Reply, Some(r.rid), false),
            NetworkBodyRef::ResponseFinal(r) => (Class::Reserve, Some(r.rid), true),
            NetworkBodyRef::Interest(_) | NetworkBodyRef::Declare(_) | NetworkBodyRef::OAM(_) => {
                (Class::Reserve, None, false)
            }
        };
        if class == Class::Request && self.requests_stopped.load(Ordering::Acquire) {
            // The face of this transport is being closed: its pending queries end with it.
            return Err(self.refused(Refusal::Closed));
        }
        let branch = lifetime.and_then(|l| l.branch.clone());

        // A droppable message is admitted while its priority holds less than the queue of an
        // unselected link can. A message that asks to be the only blocking one of its priority
        // is droppable when another one is already waiting.
        let mut droppable = class != Class::Reserve && msg.is_droppable();
        let mut block_first = false;
        #[cfg(feature = "unstable")]
        if class != Class::Reserve
            && msg.congestion_control() == zenoh_protocol::core::CongestionControl::BlockFirst
        {
            if self.block_first[lane].swap(true, Ordering::AcqRel) {
                droppable = true;
            } else {
                block_first = true;
            }
        }
        let give_slot_back = |sender: &Self| {
            if block_first {
                sender.block_first[lane].store(false, Ordering::Release);
            }
        };
        if droppable {
            let threshold = self.conf.queue_size[lane] * self.conf.batch.mtu as usize;
            if self.queued[lane].load(Ordering::Acquire) >= threshold {
                give_slot_back(self);
                return Err(self.refuse(Refusal::Droppable, class, rid, branch, msg, lane));
            }
        }

        // The length first, without allocating or copying; then the reservation; then one
        // buffer of exactly that length.
        let len = encoded_len(msg);
        let mut bytes_charged = len + ENTRY_CHARGE;
        let key_use = msg
            .wire_expr()
            .filter(|w| w.mapping == Mapping::Sender && w.scope != 0)
            .map(|w| w.scope);
        let (declares_key, undeclares_key) = match msg.body {
            NetworkBodyRef::Declare(d) => match &d.body {
                DeclareBody::DeclareKeyExpr(k) => (Some(k.id), None),
                DeclareBody::UndeclareKeyExpr(k) => (None, Some(k.id)),
                _ => (None, None),
            },
            _ => (None, None),
        };
        if key_use.is_some() {
            bytes_charged += KEY_CHARGE;
        }
        if undeclares_key.is_some() {
            bytes_charged += PARK_CHARGE;
        }
        // A query keeps room for another timeout in front of its head: when it is started
        // with less time than it came with, the timeout is written into its head where the
        // head stands, and nothing is asked of the allocator for it.
        let mut head = None;
        if let NetworkBodyRef::Request(r) = msg.body {
            let mut counter = Counter(0);
            let _ = Zenoh080::new().write(&mut counter, &r.payload);
            let head_len = len.saturating_sub(counter.0);
            bytes_charged += REQUEST_CHARGE + HEAD_ROOM;
            head = Some(head_len);
        }
        let room = head.map_or(0, |_| HEAD_ROOM);
        let charge = match self.reserve_for(class, lane, bytes_charged, len) {
            Ok(charge) => charge,
            Err(refusal) => {
                give_slot_back(self);
                if class == Class::Reserve {
                    // Never dropped while the transport is up: the transport is closed.
                    self.request_close(CloseReason::ReserveOverflow);
                    return Err(self.refused(Refusal::Closed));
                }
                return Err(self.refuse(refusal, class, rid, branch, msg, lane));
            }
        };
        let mut bytes = Vec::with_capacity(room + len);
        bytes.resize(room, 0);
        let mut writer = (&mut bytes).writer();
        if Zenoh080::new().write(&mut writer, msg).is_err() || bytes.len() != room + len {
            // The codec writes into a vector: this cannot fail.
            self.release(&charge);
            give_slot_back(self);
            return Err(self.refuse(Refusal::TooLarge, class, rid, branch, msg, lane));
        }

        let mut request = None;
        let expiry = match (class, &msg.body) {
            (Class::Reserve, _) => None,
            (Class::Request, NetworkBodyRef::Request(r)) => {
                // The end of the branch is routing's: the timeout of the query, or the
                // default one, from the moment routing made the branch. A query that comes
                // without a branch was made a moment ago.
                let branch_end = match lifetime {
                    Some(lifetime) => lifetime.expiry,
                    None => RequestLifetime::end(
                        now,
                        r.ext_timeout.unwrap_or(self.conf.default_query_timeout),
                    ),
                };
                let token = self.next_request.fetch_add(1, Ordering::Relaxed);
                let meta = Box::new(RequestMeta {
                    body_offset: room + head.unwrap_or(0),
                    timeout: r.ext_timeout,
                    branch_end,
                    token,
                });
                // From here on the query is one of those that have not started.
                let stopped = {
                    let mut requests = self.requests.lock().unwrap();
                    if !requests.stopped {
                        requests.waiting.insert(token, (r.id, branch.clone()));
                    }
                    requests.stopped
                };
                if stopped {
                    self.release(&charge);
                    give_slot_back(self);
                    return Err(self.refused(Refusal::Closed));
                }
                request = Some(meta);
                Some(branch_end.min(now + self.conf.max_age))
            }
            _ => Some(now + self.conf.max_age),
        };
        self.queued[lane].fetch_add(len, Ordering::AcqRel);
        self.entries.fetch_add(1, Ordering::AcqRel);
        let entry = Box::new(Entry {
            bytes,
            skip: room,
            seq: 0,
            queued_len: len,
            lane,
            reliability: msg.reliability,
            class,
            block_first,
            rid,
            is_final,
            key_use,
            declares_key,
            undeclares_key,
            admitted: now,
            expiry,
            request,
            charge,
        });
        let mut item = LinkedList::new();
        item.push_back(Item::Entry(entry));
        Ok(Prepared { sender: self, item })
    }

    /// The second half of [`Sender::admit`]: hands over, unless the transport was sealed or
    /// closed meanwhile; then the reservation is given back here.
    pub(crate) fn commit(&self, mut prepared: Prepared<'_>) -> Result<(), Refusal> {
        // The highest priority among what is handed over.
        let first = prepared.item.iter().map(Item::lane).min();
        let bytes: usize = prepared.item.iter().map(Item::len).sum();
        let wake = {
            let mut intake = self.intake.lock().unwrap();
            if intake.state == OPEN {
                intake.items.append(&mut prepared.item);
                intake.bytes += bytes;
            }
            // A task that lets a batch fill wakes by its timer; here when what was handed
            // over fills that batch or makes a step's worth, or for a message that does not
            // wait with that batch.
            match intake.fill {
                None => true,
                Some(fill) => {
                    intake.items.len() >= fill.entries
                        || intake.bytes >= fill.bytes
                        || first.is_some_and(|queue| queue < fill.queue)
                }
            }
        };
        if prepared.item.is_empty() {
            if wake {
                self.wake.notify_one();
            }
            return Ok(());
        }
        // Not handed over: what it holds is given back as it is dropped.
        drop(prepared);
        Err(self.refused(Refusal::Closed))
    }

    /// Stops the queries of this transport, for whoever is about to end the pending queries
    /// of its face: no query is started from here on, and every query that was handed over
    /// and has not started is returned, with the reports that waited to be taken. A query is
    /// either returned here, never to be sent, or it had started, and may execute.
    ///
    /// Does not wait for the task of the sender, nor for the link: only for a report that is
    /// being given to the handler at this moment, so that it has been handled when this
    /// returns. Everything else that was handed over is sent as before.
    pub(crate) fn stop_requests(&self) -> Vec<Undelivered> {
        let _delivery = self.delivery.lock().unwrap();
        let (mut undelivered, waiting) = {
            let mut requests = self.requests.lock().unwrap();
            requests.stopped = true;
            self.requests_stopped.store(true, Ordering::Release);
            (
                self.take_undelivered(),
                std::mem::take(&mut requests.waiting),
            )
        };
        self.counters
            .queries_undelivered
            .fetch_add(waiting.len(), Ordering::Relaxed);
        undelivered.extend(waiting.into_iter().map(|(_, (rid, branch))| Undelivered {
            rid,
            reason: UndeliveredReason::NotDelivered,
            branch,
        }));
        // The task frees what it holds of them.
        self.wake.notify_one();
        undelivered
    }

    /// Starts an orderly close: nothing more is admitted; the task sends what was admitted and
    /// then reports [`Step::Flushed`].
    pub(crate) fn seal(&self) {
        {
            let mut intake = self.intake.lock().unwrap();
            if intake.state == OPEN {
                intake.state = SEALED;
                self.state.store(SEALED, Ordering::Release);
            }
        }
        self.wake.notify_one();
    }

    /// [`Sender::seal`], with the reason that the Close message carries.
    pub(crate) fn seal_for_close(&self, reason: u8) {
        self.close_message_reason.store(reason, Ordering::Release);
        self.seal();
    }

    pub(super) fn close_message_reason(&self) -> u8 {
        self.close_message_reason.load(Ordering::Acquire)
    }

    /// The task of the sender has ended: nothing more is written.
    pub(crate) fn mark_done(&self) {
        self.done.cancel();
    }

    /// Waits until the task of the sender has ended.
    pub(crate) async fn done(&self) {
        self.done.cancelled().await
    }

    pub(crate) fn is_sealed(&self) -> bool {
        self.state.load(Ordering::Acquire) == SEALED
    }

    pub(crate) fn usage(&self) -> Usage {
        let mut usage = Usage {
            large: self.large.load(Ordering::Acquire),
            reserve: self.reserve.lock().unwrap().used,
            entries: self.entries.load(Ordering::Acquire),
            ..Usage::default()
        };
        for (lane, data) in self.data.iter().enumerate() {
            usage.data[lane] = data.load(Ordering::Acquire);
        }
        usage
    }

    pub(crate) fn status(&self) -> HandoverStatus {
        let usage = self.usage();
        let counters = &self.counters;
        let get = |counter: &AtomicUsize| counter.load(Ordering::Relaxed);
        HandoverStatus {
            data_bytes: usage.data,
            large_bytes: usage.large,
            reserve_bytes: usage.reserve,
            entries: usage.entries,
            sent: get(&counters.sent),
            refused_link_budget: get(&counters.refused_link_budget),
            refused_process_limit: get(&counters.refused_process_limit),
            refused_too_large: get(&counters.refused_too_large),
            refused_droppable: get(&counters.refused_droppable),
            refused_closed: get(&counters.refused_closed),
            expired: get(&counters.expired),
            discarded_at_close: get(&counters.discarded_at_close),
            replies_lost: get(&counters.replies_lost),
            queries_undelivered: get(&counters.queries_undelivered),
            completion_overflow: get(&counters.completion_overflow),
        }
    }

    /// True for the first refusal of a blocking message, and then at most once every ten
    /// seconds: the refusals worth a line in the log.
    pub(crate) fn should_report(&self, refusal: Refusal) -> bool {
        if matches!(refusal, Refusal::Droppable | Refusal::Closed) {
            return false;
        }
        let now = self.created.elapsed().as_millis() as u64 + 1;
        let last = self.last_report.load(Ordering::Relaxed);
        (last == 0 || now.saturating_sub(last) >= 10_000)
            && self
                .last_report
                .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    /// Gives the reports of unsent queries to `handler`. Whoever stops the queries of this
    /// sender meanwhile waits until `handler` returns.
    pub(crate) fn deliver_undelivered(&self, handler: impl FnOnce(Vec<Undelivered>)) {
        let _delivery = self.delivery.lock().unwrap();
        let undelivered = self.take_undelivered();
        if !undelivered.is_empty() {
            handler(undelivered);
        }
    }

    /// The queries that were not sent since the last call (bounded).
    pub(crate) fn take_undelivered(&self) -> Vec<Undelivered> {
        // With their room: nothing is kept for reports that have been taken.
        std::mem::take(&mut *self.undelivered.lock().unwrap()).into()
    }

    // -- used by the task ----------------------------------------------------------------

    /// Says which batch the task lets fill, if any (see [`Sender::commit`]).
    pub(super) fn set_filling(&self, fill: Option<Fill>) {
        self.intake.lock().unwrap().fill = fill;
    }

    /// Takes what was handed over since the last call.
    pub(super) fn take_intake(&self) -> LinkedList<Item> {
        let mut intake = self.intake.lock().unwrap();
        intake.bytes = 0;
        std::mem::take(&mut intake.items)
    }

    /// Nothing is admitted any more. Returns what was handed over and not yet taken.
    pub(super) fn close_intake(&self) -> LinkedList<Item> {
        let mut intake = self.intake.lock().unwrap();
        intake.state = CLOSED;
        self.state.store(CLOSED, Ordering::Release);
        std::mem::take(&mut intake.items)
    }

    pub(super) fn close_requested(&self) -> Option<CloseReason> {
        CloseReason::from_u8(self.close_request.load(Ordering::Acquire))
    }

    fn request_close(&self, reason: CloseReason) {
        let _ = self.close_request.compare_exchange(
            0,
            reason as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
        {
            let mut intake = self.intake.lock().unwrap();
            intake.state = CLOSED;
            self.state.store(CLOSED, Ordering::Release);
        }
        self.wake.notify_one();
    }

    /// The task is about to start a query: `write` puts its first bytes into the batch, and
    /// says whether they fitted. It is called with the table of unstarted queries locked, for
    /// the time of one copy into the batch: the query is started here or stopped there.
    pub(super) fn start_request(&self, token: u64, write: impl FnOnce() -> bool) -> Start {
        let mut requests = self.requests.lock().unwrap();
        let over = match requests.waiting.get(&token) {
            None => return Start::Stopped,
            Some((_, branch)) => branch
                .as_ref()
                .is_some_and(|branch| branch.strong_count() == 0),
        };
        if over {
            return Start::Over;
        }
        if !write() {
            return Start::NoRoom;
        }
        requests.waiting.remove(&token);
        Start::Started
    }

    /// The task gives up a query that has not started: it is reported as not sent, unless
    /// [`Sender::stop_requests`] has taken and reported it.
    pub(super) fn give_up_request(&self, token: u64, reason: UndeliveredReason) {
        let mut requests = self.requests.lock().unwrap();
        if let Some((rid, branch)) = requests.waiting.remove(&token) {
            // With the table locked: a report is either among those that `stop_requests`
            // returns, or made after it for a query that it did not see.
            self.report_undelivered(rid, reason, branch);
        }
    }

    /// Reports a query as not sent.
    pub(super) fn report_undelivered(
        &self,
        rid: RequestId,
        reason: UndeliveredReason,
        branch: Option<Weak<dyn Any + Send + Sync>>,
    ) {
        self.counters
            .queries_undelivered
            .fetch_add(1, Ordering::Relaxed);
        {
            let mut ring = self.undelivered.lock().unwrap();
            if ring.len() >= COMPLETION_CAPACITY {
                // The branch ends by its routing timeout.
                self.counters
                    .completion_overflow
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            ring.push_back(Undelivered {
                rid,
                reason,
                branch,
            });
        }
        self.completion_wake.notify_one();
    }

    /// Gives back what an entry holds, when it has been sent, discarded or refused.
    pub(super) fn forget(&self, entry: &Entry) {
        self.release(&entry.charge);
        self.queued[entry.lane].fetch_sub(entry.queued_len, Ordering::AcqRel);
        self.entries.fetch_sub(1, Ordering::AcqRel);
        if entry.block_first {
            self.block_first[entry.lane].store(false, Ordering::Release);
        }
    }

    /// Takes room in the reserve for something the task itself creates (a marker, the record
    /// of a reply that expired).
    pub(super) fn reserve_take(&self, bytes: usize) -> Option<Charge> {
        self.reserve_for(Class::Reserve, 0, bytes, 0).ok()
    }

    /// Counts an entry that the task itself creates.
    pub(super) fn count_entry(&self, lane: usize, len: usize) {
        self.queued[lane].fetch_add(len, Ordering::AcqRel);
        self.entries.fetch_add(1, Ordering::AcqRel);
    }

    pub(super) fn loss_record_consumed(&self) {
        self.loss_records.fetch_sub(1, Ordering::AcqRel);
    }

    pub(super) fn release(&self, charge: &Charge) {
        match charge.kind {
            PoolKind::Data(lane) => {
                self.data[lane].fetch_sub(charge.bytes, Ordering::AcqRel);
                self.pool.give(charge.bytes);
            }
            PoolKind::Large => {
                self.large.fetch_sub(charge.bytes, Ordering::AcqRel);
                self.pool.give(charge.bytes);
            }
            PoolKind::Reserve => {
                // While the sender lives, only the part above the minimum of the link came
                // from the process pool, and the minimum is kept. When it has ended, what is
                // given back goes to the process pool whole.
                let mut reserve = self.reserve.lock().unwrap();
                let kept = if reserve.ended {
                    0
                } else {
                    self.conf.reserve_min_bytes
                };
                let after = reserve.used - charge.bytes;
                self.pool
                    .give(reserve.used.saturating_sub(kept) - after.saturating_sub(kept));
                reserve.used = after;
            }
        }
    }

    /// The sender has ended: the minimum reserve of the link goes back to the process pool,
    /// once, except what is still held of it. A producer that prepared a control message
    /// before the end and hands it over after it gives that part back itself, when its
    /// message is refused: until then the bytes exist, and the pool counts them.
    pub(super) fn release_minimum(&self) {
        let mut reserve = self.reserve.lock().unwrap();
        if !reserve.ended {
            reserve.ended = true;
            self.pool
                .give(self.conf.reserve_min_bytes.saturating_sub(reserve.used));
        }
    }

    fn reserve_for(
        &self,
        class: Class,
        lane: usize,
        bytes: usize,
        encoded_len: usize,
    ) -> Result<Charge, Refusal> {
        let conf = &self.conf;
        if class == Class::Reserve {
            // The minimum of the link was taken at activation: the reserve is used up to it
            // without asking the process pool.
            let min = conf.reserve_min_bytes;
            let mut reserve = self.reserve.lock().unwrap();
            let kept = if reserve.ended { 0 } else { min };
            let after = reserve
                .used
                .checked_add(bytes)
                .filter(|sum| *sum <= conf.reserve_max_bytes.max(min))
                .ok_or(Refusal::LinkBudget)?;
            let above = after.saturating_sub(kept) - reserve.used.saturating_sub(kept);
            if above > 0 && !self.pool.try_take(above) {
                return Err(Refusal::ProcessLimit);
            }
            reserve.used = after;
            return Ok(Charge {
                kind: PoolKind::Reserve,
                bytes,
            });
        }
        if bytes > conf.data_bytes.max(conf.large_bytes) {
            return Err(Refusal::TooLarge);
        }
        let longer_than_a_batch = encoded_len + 16 > conf.batch.mtu as usize;
        let kind = if try_add(&self.data[lane], bytes, conf.data_bytes) {
            PoolKind::Data(lane)
        } else if longer_than_a_batch && try_add(&self.large, bytes, conf.large_bytes) {
            PoolKind::Large
        } else {
            return Err(Refusal::LinkBudget);
        };
        if !self.pool.try_take(bytes) {
            match kind {
                PoolKind::Data(lane) => self.data[lane].fetch_sub(bytes, Ordering::AcqRel),
                _ => self.large.fetch_sub(bytes, Ordering::AcqRel),
            };
            return Err(Refusal::ProcessLimit);
        }
        Ok(Charge { kind, bytes })
    }

    /// Counts a refusal and gives it its outcome.
    fn refuse(
        &self,
        refusal: Refusal,
        class: Class,
        rid: Option<RequestId>,
        branch: Option<Weak<dyn Any + Send + Sync>>,
        msg: NetworkMessageRef,
        lane: usize,
    ) -> Refusal {
        match (class, rid) {
            (Class::Request, Some(rid)) => {
                self.report_undelivered(rid, UndeliveredReason::NotDelivered, branch)
            }
            (Class::Reply, Some(rid)) => {
                self.record_lost_reply(rid, msg.wire_expr().and_then(reply_key), lane)
            }
            _ => {}
        }
        self.refused(refusal)
    }

    fn refused(&self, refusal: Refusal) -> Refusal {
        let counter = match refusal {
            Refusal::LinkBudget => &self.counters.refused_link_budget,
            Refusal::ProcessLimit => &self.counters.refused_process_limit,
            Refusal::TooLarge => &self.counters.refused_too_large,
            Refusal::Droppable => &self.counters.refused_droppable,
            Refusal::Closed => &self.counters.refused_closed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        refusal
    }

    /// A reply was refused: the task must learn it before the final of the query, so the
    /// record goes through the intake like a message, and the error reply that stands for the
    /// dropped replies takes its place there. If it cannot be recorded, the transport is
    /// closed.
    fn record_lost_reply(&self, rid: RequestId, key: Option<&str>, lane: usize) {
        self.counters.replies_lost.fetch_add(1, Ordering::Relaxed);
        if !try_add(&self.loss_records, 1, LOSS_CAPACITY) {
            self.request_close(CloseReason::ReserveOverflow);
            return;
        }
        // The room first, then the record and its copy of the key.
        let charge = LOSS_CHARGE + key.map_or(0, |key| key.len() + ALLOCATION);
        if self.reserve_for(Class::Reserve, 0, charge, 0).is_err() {
            self.loss_records.fetch_sub(1, Ordering::AcqRel);
            self.request_close(CloseReason::ReserveOverflow);
            return;
        }
        let key: Option<Box<str>> = key.map(Box::from);
        let mut item = LinkedList::new();
        item.push_back(Item::ReplyLost(rid, key, lane));
        {
            let mut intake = self.intake.lock().unwrap();
            if intake.state == OPEN {
                intake.items.append(&mut item);
            }
        }
        if item.is_empty() {
            self.wake.notify_one();
        } else {
            self.loss_records.fetch_sub(1, Ordering::AcqRel);
            self.release(&Charge {
                kind: PoolKind::Reserve,
                bytes: charge,
            });
        }
    }
}

/// Counts what the codec would write.
struct Counter(usize);

impl Writer for Counter {
    fn write(&mut self, bytes: &[u8]) -> Result<NonZeroUsize, DidntWrite> {
        self.0 += bytes.len();
        NonZeroUsize::new(bytes.len()).ok_or(DidntWrite)
    }

    fn write_exact(&mut self, bytes: &[u8]) -> Result<(), DidntWrite> {
        self.0 += bytes.len();
        Ok(())
    }

    fn remaining(&self) -> usize {
        usize::MAX
    }

    unsafe fn with_slot<F>(&mut self, len: usize, write: F) -> Result<NonZeroUsize, DidntWrite>
    where
        F: FnOnce(&mut [u8]) -> usize,
    {
        let mut slot = [0_u8; 32];
        let written = if len <= slot.len() {
            write(&mut slot[..len])
        } else {
            write(&mut vec![0_u8; len])
        };
        self.0 += written;
        NonZeroUsize::new(written).ok_or(DidntWrite)
    }
}

/// The length of the encoding of a message, without encoding it into memory.
pub(super) fn encoded_len(msg: NetworkMessageRef) -> usize {
    let mut counter = Counter(0);
    let _ = Zenoh080::new().write(&mut counter, msg);
    counter.0
}
