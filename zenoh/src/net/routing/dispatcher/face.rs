//
// Copyright (c) 2023 ZettaScale Technology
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
use std::{
    any::Any,
    collections::{HashMap, VecDeque},
    fmt::{self, Debug},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Weak,
    },
    time::{Duration, Instant},
};

use arc_swap::ArcSwapOption;
use itertools::Itertools;
use tokio_util::sync::CancellationToken;
use zenoh_collections::IntHashMap;
use zenoh_keyexpr::keyexpr;
use zenoh_protocol::{
    core::{Bound, ExprId, Region, Reliability, WhatAmI, WireExpr, ZenohIdProto},
    network::{
        interest::{InterestId, InterestMode, InterestOptions},
        Mapping, Push, Request, RequestId, Response, ResponseFinal,
    },
    zenoh::RequestBody,
};
use zenoh_sync::get_mut_unchecked;
use zenoh_task::TaskController;
use zenoh_transport::multicast::TransportMulticast;

use super::{
    super::gateway::*, interests::PendingCurrentInterest, resource::*, tables::TablesLock,
};
use crate::net::{
    primitives::{EPrimitives, McastMux, Mux, Primitives},
    routing::{
        dispatcher::{
            interests::{finalize_pending_interests, RemoteInterest},
            queries::{
                finalize_pending_queries, merge_qabl_infos, route_send_response,
                route_send_response_final, Query,
            },
            region::RegionMap,
            tables::Tables,
        },
        hat::{DispatcherContext, UnregisterFaceEntitiesResult},
        interceptor::{
            EgressInterceptor, IngressInterceptor, InterceptorFactory, InterceptorTrait,
            InterceptorsChain,
        },
    },
};

#[derive(Debug)]
pub(crate) struct InterestState {
    face: FaceId,
    pub(crate) options: InterestOptions,
    pub(crate) res: Option<Arc<Resource>>,
    pub(crate) finalized: bool,
}

impl InterestState {
    pub(crate) fn new(
        face: FaceId,
        options: InterestOptions,
        res: Option<Arc<Resource>>,
        finalized: bool,
    ) -> Self {
        let mut interest = Self {
            face,
            options,
            res,
            finalized: false,
        };
        if finalized {
            interest.set_finalized();
        }
        interest
    }

    #[tracing::instrument(level = "debug", ret)]
    pub(crate) fn set_finalized(&mut self) {
        self.finalized = true;
        if self.options.subscribers() || self.options.queryables() {
            if let Some(res) = self.res.as_mut().map(get_mut_unchecked) {
                if let Some(ctx) = res.face_ctxs.get_mut(&self.face).map(get_mut_unchecked) {
                    if self.options.subscribers() {
                        ctx.subscriber_interest_finalized = true;
                    }
                    if self.options.queryables() {
                        ctx.queryable_interest_finalized = true;
                    }
                }
            }
        }
    }
}

impl InterestState {
    /// Undoes [`InterestState::set_finalized`] when the interest goes away. The remote stops
    /// sending declarations for this resource, so the flags must not keep claiming that the
    /// face's declarations are complete, or data routed on them would be dropped.
    pub(crate) fn unset_finalized(&mut self) {
        if !self.finalized {
            return;
        }
        if let Some(res) = self.res.as_mut().map(get_mut_unchecked) {
            if let Some(ctx) = res.face_ctxs.get_mut(&self.face).map(get_mut_unchecked) {
                if self.options.subscribers() {
                    ctx.subscriber_interest_finalized = false;
                }
                if self.options.queryables() {
                    ctx.queryable_interest_finalized = false;
                }
            }
        }
    }
}

impl PartialEq<RemoteInterest> for InterestState {
    fn eq(&self, other: &RemoteInterest) -> bool {
        self.options == other.options && self.res == other.res
    }
}

pub(crate) type FaceId = usize;

/// Allocator of the [`ExprId`]s this node declares to a face.
///
/// Hands out never-used ids first, then released ids in release order, so a released id is
/// reused as late as possible. A released id is not handed out again before `min_age` has passed
/// since its release was sent, so that the peer has had that long to process the release before
/// the id can mean another key. Allocation is amortized O(1) and returns `None` once no id is
/// available.
pub(crate) struct ExprIdAllocator {
    next_fresh: u32,
    /// Ids this node released, with the time their release was sent. Only ever appended with a
    /// monotonic time, so it is ordered by release time.
    released: VecDeque<(ExprId, Instant)>,
    /// Ids that are free for this node and need no wait (never used, or released long enough
    /// ago) but were held by the peer's mappings when last looked at.
    skipped: VecDeque<ExprId>,
    exhaustion_reported: bool,
}

impl Default for ExprIdAllocator {
    fn default() -> Self {
        Self {
            next_fresh: 1,
            released: VecDeque::new(),
            skipped: VecDeque::new(),
            exhaustion_reported: false,
        }
    }
}

impl ExprIdAllocator {
    /// Returns an id for which `in_use` is false and, if it was released, whose release was sent
    /// at least `min_age` before `now`; or `None` when there is none.
    pub(crate) fn allocate(
        &mut self,
        in_use: impl Fn(ExprId) -> bool,
        now: Instant,
        min_age: Duration,
    ) -> Option<ExprId> {
        while self.next_fresh <= u32::from(ExprId::MAX) {
            let id = self.next_fresh as ExprId;
            self.next_fresh += 1;
            if !in_use(id) {
                return Some(id);
            }
            self.skipped.push_back(id);
        }
        while let Some(&(id, since)) = self.released.front() {
            if now.saturating_duration_since(since) < min_age {
                break;
            }
            self.released.pop_front();
            if !in_use(id) {
                return Some(id);
            }
            self.skipped.push_back(id);
        }
        for _ in 0..self.skipped.len() {
            let id = self.skipped.pop_front()?;
            if !in_use(id) {
                return Some(id);
            }
            self.skipped.push_back(id);
        }
        None
    }

    /// Makes `id` available again from `min_age` after `released_at`, the time its release was
    /// sent. `released_at` must not be earlier than that of a previous release.
    pub(crate) fn release(&mut self, id: ExprId, released_at: Instant) {
        self.released.push_back((id, released_at));
        self.exhaustion_reported = false;
    }
}

pub struct FaceState {
    pub(crate) id: FaceId,
    pub(crate) zid: ZenohIdProto,
    pub(crate) whatami: WhatAmI,
    pub(crate) region: Region,
    pub(crate) remote_bound: Bound,
    pub(crate) primitives: Arc<dyn crate::net::primitives::EPrimitives + Send + Sync>,
    pub(crate) local_interests: HashMap<InterestId, InterestState>,
    pub(crate) remote_key_interests: HashMap<InterestId, Option<Arc<Resource>>>,
    pub(crate) pending_current_interests: HashMap<InterestId, PendingCurrentInterest>,
    pub(crate) local_mappings: IntHashMap<ExprId, Arc<Resource>>,
    pub(crate) remote_mappings: IntHashMap<ExprId, Arc<Resource>>,
    pub(crate) local_expr_ids: ExprIdAllocator,
    pub(crate) next_qid: RequestId,
    /// Pending queries sent to this face.
    ///
    /// # Safety
    /// Access to this field is synchronized across all faces with
    /// [`super::tables::TablesLock::queries_lock`]; it is unsound to read/write this field without
    /// acquiring the lock.
    pub(crate) pending_queries: HashMap<RequestId, (Arc<Query>, CancellationToken)>,
    pub(crate) mcast_group: Option<TransportMulticast>,
    pub(crate) in_interceptors: Option<Arc<ArcSwapOption<InterceptorsChain>>>,
    /// Map from `Region` to `HatFace`.
    pub(crate) hats: RegionMap<Box<dyn Any + Send + Sync>>,
    pub(crate) task_controller: TaskController,
    pub(crate) is_local: bool,
    /// Whether the face was closed, see [`FaceState::is_closed`].
    closed: AtomicBool,
    /// Whether this node declares and uses no expression id toward this face (egress), because
    /// what it sends there is not written on one ordered stream
    /// (`TransportUnicast::has_one_ordered_stream` is false when the face is created:
    /// per-priority streams, a datagram companion, multilink, UDP multicast). An expression id needs one ordered channel between
    /// its declaration, its uses and its release: otherwise a `DeclareKeyExpr`, sent at Control
    /// priority, can be read after a message of another priority that uses the id, and a message
    /// that uses an id can be read after the id was released and given to another key.
    ///
    /// On such a face this node allocates no id, whatever key expressions the face's interests
    /// ask for, encodes no id in what it sends (neither its own nor one the face declared), and
    /// its interests sent there do not ask for key expressions. Ingress is unchanged: a
    /// `DeclareKeyExpr` from the face is still registered and the face's own ids resolved, so a
    /// peer without this rule keeps working as far as its own ordering allows.
    ///
    /// Computed once, when the face is created, from a snapshot of the transport's links. It
    /// assumes that the same ordered send stream carries everything to the face for its whole
    /// life. That holds where each pair of nodes is connected by one link dialed one way; it is
    /// not enforced (see `TransportUnicast::has_one_ordered_stream`). A link that joins later and
    /// makes the transport read as not ordered is reported once, best-effort (see
    /// [`FaceState::link_set_changed`]); a replacement of the same class (a reconnect while the
    /// first link is being removed) changes the stream and is not detected.
    pub(crate) no_key_ids: bool,
    /// Set when, after the transport's first link, a link joined the transport of a face that
    /// uses expression ids and the transport then read as not one ordered stream; only to report
    /// it once. Nothing else changes.
    pub(crate) link_set_changed: AtomicBool,
    #[cfg(feature = "stats")]
    pub(crate) stats: Option<zenoh_stats::TransportStats>,
}

pub(crate) struct FaceStateBuilder(FaceState);

impl FaceStateBuilder {
    pub(crate) fn new(
        id: usize,
        zid: ZenohIdProto,
        region: Region,
        remote_bound: Bound,
        primitives: Arc<dyn EPrimitives + Send + Sync>,
        hats: RegionMap<Box<dyn Any + Send + Sync>>,
    ) -> Self {
        FaceStateBuilder(FaceState {
            id,
            zid,
            whatami: WhatAmI::default(),
            region,
            remote_bound,
            primitives,
            local_interests: HashMap::new(),
            remote_key_interests: HashMap::new(),
            pending_current_interests: HashMap::new(),
            local_mappings: IntHashMap::new(),
            remote_mappings: IntHashMap::new(),
            local_expr_ids: ExprIdAllocator::default(),
            next_qid: 0,
            pending_queries: HashMap::new(),
            mcast_group: None,
            in_interceptors: None,
            hats,
            task_controller: TaskController::default(),
            is_local: false,
            closed: AtomicBool::new(false),
            no_key_ids: false,
            link_set_changed: AtomicBool::new(false),
            #[cfg(feature = "stats")]
            stats: None,
        })
    }

    pub(crate) fn whatami(mut self, whatami: WhatAmI) -> Self {
        self.0.whatami = whatami;
        self
    }

    pub(crate) fn ingress_interceptors(
        mut self,
        in_interceptors: Arc<ArcSwapOption<InterceptorsChain>>,
    ) -> Self {
        self.0.in_interceptors = Some(in_interceptors);
        self
    }

    pub(crate) fn multicast_group(mut self, mcast_group: TransportMulticast) -> Self {
        self.0.mcast_group = Some(mcast_group);
        self
    }

    /// See [`FaceState::no_key_ids`]: whether what this node sends to the face travels on one
    /// ordered reliable stream.
    pub(crate) fn one_ordered_stream(mut self, one_ordered_stream: bool) -> Self {
        self.0.no_key_ids = !one_ordered_stream;
        self
    }

    pub(crate) fn local(mut self, is_local: bool) -> Self {
        self.0.is_local = is_local;
        self
    }

    #[cfg(feature = "stats")]
    pub(crate) fn stats(mut self, stats: zenoh_stats::TransportStats) -> Self {
        self.0.stats = Some(stats);
        self
    }

    pub(crate) fn build(self) -> FaceState {
        #[cfg(feature = "stats")]
        debug_assert!(
            self.0.is_local || self.0.stats.is_some(),
            "non-local faces must be built with transport stats"
        );
        self.0
    }
}

impl FaceState {
    #[inline]
    pub(crate) fn get_mapping(
        &self,
        prefixid: &ExprId,
        mapping: Mapping,
    ) -> Option<&std::sync::Arc<Resource>> {
        match mapping {
            Mapping::Sender => self.remote_mappings.get(prefixid),
            Mapping::Receiver => {
                let res = self.local_mappings.get(prefixid);
                if let Some(res) = res {
                    // the peer addressed us with our id: keep it from being released
                    res.mark_expr_id_used();
                }
                res
            }
        }
    }

    #[inline]
    pub(crate) fn get_sent_mapping(
        &self,
        prefixid: &ExprId,
        mapping: Mapping,
    ) -> Option<&std::sync::Arc<Resource>> {
        match mapping {
            Mapping::Sender => self.local_mappings.get(prefixid),
            Mapping::Receiver => self.remote_mappings.get(prefixid),
        }
    }

    /// Allocates an id for a key expression this node declares to the face, or returns `None`
    /// when no id is available (see [`ExprIdAllocator`]).
    pub(crate) fn next_local_expr_id(&mut self, now: Instant, min_age: Duration) -> Option<ExprId> {
        let (local, remote) = (&self.local_mappings, &self.remote_mappings);
        let id = self.local_expr_ids.allocate(
            |id| local.contains_key(&id) || remote.contains_key(&id),
            now,
            min_age,
        );
        if id.is_none() && !self.local_expr_ids.exhaustion_reported {
            self.local_expr_ids.exhaustion_reported = true;
            tracing::warn!(
                "{} ExprId space exhausted ({} local + {} remote mappings): declaring key \
                 expressions as full strings until an id is released",
                self,
                self.local_mappings.len(),
                self.remote_mappings.len()
            );
        }
        id
    }

    pub(crate) fn update_interceptors_caches(&self, res: &mut Arc<Resource>) {
        // Callers create or keep the face's context in `res` first. Should one not, a missing
        // cache is recomputed on use; a panic here would happen with the tables locked.
        if !res.face_ctxs.contains_key(&self.id) {
            zenoh_core::bug!("Interceptor caches updated without a context of the face");
            return;
        }
        if let Some(interceptor) = self.in_interceptors.as_ref().map(|itor| itor.load()) {
            if let Some(interceptor) = interceptor.as_ref() {
                {
                    if let Some(expr) = res.keyexpr() {
                        let cache = interceptor.compute_keyexpr_cache(expr);
                        get_mut_unchecked(
                            get_mut_unchecked(res).face_ctxs.get_mut(&self.id).unwrap(),
                        )
                        .in_interceptor_cache = InterceptorCache::new(cache, interceptor.version);
                    }
                }
            }
        }

        if let Some(interceptor) = self
            .primitives
            .as_any()
            .downcast_ref::<Mux>()
            .map(|mux| mux.interceptor.load())
        {
            if let Some(interceptor) = interceptor.as_ref() {
                if let Some(expr) = res.keyexpr() {
                    let cache = interceptor.compute_keyexpr_cache(expr);
                    get_mut_unchecked(
                        get_mut_unchecked(res).face_ctxs.get_mut(&self.id).unwrap(),
                    )
                    .e_interceptor_cache = InterceptorCache::new(cache, interceptor.version);
                }
            }
        }

        if let Some(interceptor) = self
            .primitives
            .as_any()
            .downcast_ref::<McastMux>()
            .map(|mux| mux.interceptor.load())
        {
            if let Some(interceptor) = interceptor.as_ref() {
                if let Some(expr) = res.keyexpr() {
                    let cache = interceptor.compute_keyexpr_cache(expr);
                    get_mut_unchecked(
                        get_mut_unchecked(res).face_ctxs.get_mut(&self.id).unwrap(),
                    )
                    .e_interceptor_cache = InterceptorCache::new(cache, interceptor.version);
                }
            }
        }
    }

    pub(crate) fn set_interceptors_from_factories(
        &self,
        factories: &[InterceptorFactory],
        version: usize,
    ) {
        if let Some(mux) = self.primitives.as_any().downcast_ref::<Mux>() {
            let (ingress, egress): (Vec<_>, Vec<_>) = factories
                .iter()
                .map(|itor| itor.new_transport_unicast(&mux.handler))
                .unzip();
            let (ingress, egress) = (
                InterceptorsChain::new(ingress.into_iter().flatten().collect::<Vec<_>>(), version),
                InterceptorsChain::new(egress.into_iter().flatten().collect::<Vec<_>>(), version),
            );
            mux.interceptor
                .store((!egress.is_empty()).then(|| egress.into()));
            self.in_interceptors
                .as_ref()
                .expect("face in_interceptors should not be None when primitives are Mux")
                .store(ingress.into());
        } else if let Some(mux) = self.primitives.as_any().downcast_ref::<McastMux>() {
            let interceptor = InterceptorsChain::new(
                factories
                    .iter()
                    .filter_map(|itor| itor.new_transport_multicast(&mux.handler))
                    .collect::<Vec<EgressInterceptor>>(),
                version,
            );
            mux.interceptor.store(interceptor.into());
            debug_assert!(self.in_interceptors.is_none());
        } else if let Some(transport) = &self.mcast_group {
            let interceptor = InterceptorsChain::new(
                factories
                    .iter()
                    .filter_map(|itor| itor.new_peer_multicast(transport))
                    .collect::<Vec<IngressInterceptor>>(),
                version,
            );
            self.in_interceptors
                .as_ref()
                .expect("face in_interceptors should not be None when mcast_group is set")
                .store(interceptor.into());
        }
    }
}

impl FaceState {
    /// Whether the face was closed ([`Face::send_close`]): it is no longer in the tables, what
    /// it had declared is unregistered, and nothing will unregister what it would declare now.
    /// A closed face accepts no declaration, no interest, no publication and no query.
    ///
    /// A transport stops its read tasks before it closes its face, so no message comes on a
    /// closed face in that order. A leaf router closes the face of its north remote earlier,
    /// when the next remote takes over, while the old transport may still be reading.
    ///
    /// The flag is set once, with [`TablesLock::ctrl_lock`] and the write lock of
    /// [`TablesLock::tables`] held, in the critical section that unregisters the face. Read
    /// it with one of the two held, the one under which the message is processed: the message
    /// is then processed entirely before the face is unregistered, or not at all.
    #[inline]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

impl fmt::Display for FaceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}:{}", self.region, self.zid.short(), self.id)
    }
}

impl fmt::Debug for FaceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaceState")
            .field("id", &self.id)
            .field("zid", &self.zid)
            .field("region", &self.region)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct WeakFace {
    pub(crate) tables: Weak<TablesLock>,
    pub(crate) state: Weak<FaceState>,
}

impl WeakFace {
    pub fn upgrade(&self) -> Option<Face> {
        Some(Face {
            tables: self.tables.upgrade()?,
            state: self.state.upgrade()?,
        })
    }
}

#[derive(Clone)]
pub struct Face {
    pub(crate) tables: Arc<TablesLock>,
    pub(crate) state: Arc<FaceState>,
}

impl fmt::Debug for Face {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.state, f)
    }
}

impl fmt::Display for Face {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Display::fmt(&self.state, f)
    }
}

impl Face {
    pub fn downgrade(&self) -> WeakFace {
        WeakFace {
            tables: Arc::downgrade(&self.tables),
            state: Arc::downgrade(&self.state),
        }
    }

    pub(crate) fn reject_interest(&self, interest_id: u32) {
        if let Some(interest) = self.state.pending_current_interests.get(&interest_id) {
            interest.rejection_token.cancel();
        }
    }

    /// Resolves `expr` to a [`Resource`] (creating it if needed), acquires the [`Tables`] write
    /// lock, then calls `f(tables, resource)`.
    ///
    /// Returns early without calling `f` if the wire-expr scope is unknown.
    /// Use this for **declare** operations where the resource must exist after the call.
    pub(crate) fn with_mapped_expr<F>(&self, expr: &WireExpr<'_>, mut f: F)
    where
        F: FnMut(&mut Tables, Arc<Resource>),
    {
        let rtables = self.tables.tables.read().unwrap();
        let Some(mut prefix) = rtables
            .data
            .get_mapping(&self.state, &expr.scope, expr.mapping)
            .cloned()
        else {
            tracing::error!(?expr.scope, ?expr.mapping, "Unknown wire expr");
            return;
        };

        let (res, mut wtables) = if let Some(res) =
            Resource::get_resource(&prefix, &expr.suffix).filter(|r| r.ctx.is_some())
        {
            drop(rtables);
            (res, self.tables.tables.write().unwrap())
        } else {
            let mut fullexpr = prefix.expr().to_string();
            fullexpr.push_str(expr.suffix.as_ref());
            let mut matches = keyexpr::new(fullexpr.as_str())
                .map(|ke| Resource::get_matches(&rtables.data, ke))
                .unwrap_or_default();
            drop(rtables);
            let mut wtables = self.tables.tables.write().unwrap();
            let tables = &mut *wtables;
            let mut res = Resource::make_resource(tables, &mut prefix, expr.suffix.as_ref());
            matches.push(Arc::downgrade(&res));
            Resource::match_resource(&tables.data, &mut res, matches);
            (res, wtables)
        };

        tracing::debug!(?expr, expr.mapped = ?res);

        let tables = &mut *wtables;
        f(tables, res)

        // wtables is dropped
    }

    /// Like [`Face::with_mapped_expr`], but `expr` may be absent.
    ///
    /// If `expr` is `Some`, resolves it to a resource (creating it if needed) and calls
    /// `f(tables, Some(resource))`.  If `expr` is `None`, acquires the write lock and calls
    /// `f(tables, None)` directly.
    pub(crate) fn with_mapped_optional_expr<F>(&self, expr: Option<&WireExpr<'_>>, mut f: F)
    where
        F: FnMut(&mut Tables, Option<Arc<Resource>>),
    {
        match expr {
            Some(expr) => self.with_mapped_expr(expr, |tables, res| f(tables, Some(res))),
            None => {
                let mut wtables = self.tables.tables.write().unwrap();
                let tables = &mut *wtables;

                f(tables, None)

                // wtables is dropped
            }
        }
    }

    /// Like [`Face::with_mapped_expr`], but `expr` may be empty (as in undeclare messages).
    ///
    /// If `expr` is non-empty, looks up the resource and calls `f(tables, Some(resource))`.
    /// If `expr` is empty, acquires the write lock and calls `f(tables, None)`.
    /// Returns early without calling `f` if the mapping is unknown.
    ///
    /// When `make_if_unknown` is `false`, the resource must already exist; returns early if not
    /// found.  When `true`, an unknown resource is created (and matched) before calling `f`.
    pub(crate) fn with_mapped_nullable_expr<F>(
        &self,
        expr: &WireExpr<'_>,
        make_if_unknown: bool,
        mut f: F,
    ) where
        F: FnMut(&mut Tables, Option<Arc<Resource>>),
    {
        let (res, mut wtables) = if !expr.is_empty() {
            let rtables = self.tables.tables.read().unwrap();

            let Some(mut prefix) = rtables
                .data
                .get_mapping(&self.state, &expr.scope, expr.mapping)
                .cloned()
            else {
                tracing::error!(?expr.scope, ?expr.mapping, "Unknown wire expr");
                return;
            };

            // NOTE(regions): this block differs from `with_mapped_expr` in that it doesn't
            // unconditionally make unknown resources. A node without context is only an
            // intermediate chunk of a longer key: it holds no entity and is treated as unknown.
            if let Some(res) =
                Resource::get_resource(&prefix, &expr.suffix).filter(|r| r.ctx.is_some())
            {
                drop(rtables);
                (Some(res), self.tables.tables.write().unwrap())
            } else if make_if_unknown {
                let mut fullexpr = prefix.expr().to_string();
                fullexpr.push_str(expr.suffix.as_ref());
                let mut matches = keyexpr::new(fullexpr.as_str())
                    .map(|ke| Resource::get_matches(&rtables.data, ke))
                    .unwrap_or_default();
                drop(rtables);
                let mut wtables = self.tables.tables.write().unwrap();
                let mut res =
                    Resource::make_resource(&mut wtables, &mut prefix, expr.suffix.as_ref());
                matches.push(Arc::downgrade(&res));
                Resource::match_resource(&wtables.data, &mut res, matches);
                (Some(res), wtables)
            } else {
                tracing::error!(?prefix, suffix = ?expr.suffix, "Unknown resource");
                return;
            }
        } else {
            (None, self.tables.tables.write().unwrap())
        };

        tracing::debug!(?expr, expr.mapped = ?res);

        let tables = &mut *wtables;

        f(tables, res)

        // wtables is dropped
    }
}

impl Primitives for Face {
    fn send_interest(&self, msg: &mut zenoh_protocol::network::Interest) {
        let ctrl_lock = zlock!(self.tables.ctrl_lock);
        if self.state.is_closed() {
            tracing::debug!(src = %self, id = msg.id, "Interest dropped: the face is closed");
            return;
        }
        if msg.mode != InterestMode::Final {
            let mut declares = vec![];
            self.interest(msg, &mut |p, m| declares.push((p.clone(), m)));
            drop(ctrl_lock);
            for (p, m) in declares {
                m.with_mut(|m| p.send_declare(m));
            }
        } else {
            self.interest_final(msg);
        }
    }

    fn send_declare(&self, msg: &mut zenoh_protocol::network::Declare) {
        let ctrl_lock = zlock!(self.tables.ctrl_lock);
        if self.state.is_closed() {
            tracing::debug!(src = %self, "Declaration dropped: the face is closed");
            return;
        }
        match &mut msg.body {
            zenoh_protocol::network::DeclareBody::DeclareKeyExpr(m) => {
                register_expr(&self.tables, &mut self.state.clone(), m.id, &m.wire_expr);
            }
            zenoh_protocol::network::DeclareBody::UndeclareKeyExpr(m) => {
                unregister_expr(&self.tables, &mut self.state.clone(), m.id);
            }
            zenoh_protocol::network::DeclareBody::DeclareSubscriber(m) => {
                let mut declares = vec![];
                self.declare_subscriber(
                    m.id,
                    &m.wire_expr,
                    &SubscriberInfo,
                    msg.ext_nodeid.node_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::UndeclareSubscriber(m) => {
                let mut declares = vec![];
                self.undeclare_subscriber(
                    m.id,
                    &m.ext_wire_expr.wire_expr,
                    msg.ext_nodeid.node_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::DeclareQueryable(m) => {
                let mut declares = vec![];
                self.declare_queryable(
                    m.id,
                    &m.wire_expr,
                    &m.ext_info,
                    msg.ext_nodeid.node_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::UndeclareQueryable(m) => {
                let mut declares = vec![];
                self.undeclare_queryable(
                    m.id,
                    &m.ext_wire_expr.wire_expr,
                    msg.ext_nodeid.node_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::DeclareToken(m) => {
                let mut declares = vec![];
                self.declare_token(
                    m.id,
                    &m.wire_expr,
                    msg.ext_nodeid.node_id,
                    msg.interest_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::UndeclareToken(m) => {
                let mut declares = vec![];
                self.undeclare_token(
                    m.id,
                    &m.ext_wire_expr,
                    msg.ext_nodeid.node_id,
                    &mut |p, m| declares.push((p.clone(), m)),
                );
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
            zenoh_protocol::network::DeclareBody::DeclareFinal(_) => {
                let Some(id) = msg.interest_id else {
                    tracing::error!("Received DeclareFinal without interest id");
                    return;
                };

                let mut wtables = zwrite!(self.tables.tables);
                let mut declares = vec![];
                self.declare_final(&mut wtables, id, msg.ext_nodeid.node_id, &mut |p, m| {
                    declares.push((p.clone(), m))
                });

                drop(wtables);
                drop(ctrl_lock);
                for (p, m) in declares {
                    m.with_mut(|m| p.send_declare(m));
                }
            }
        }
    }

    #[inline]
    fn send_push_consume(&self, msg: &mut Push, reliability: Reliability, consume: bool) {
        let _span = tracing::enabled!(tracing::Level::DEBUG).then(|| {
            tracing::debug_span!(
                "send_push",
                expr = %msg.wire_expr,
                is_reliable = bool::from(reliability),
                consume,
            )
            .entered()
        });

        route_data(&self.tables, &self.state, msg, reliability, consume);
    }

    #[tracing::instrument(level = "debug", skip(msg), fields(id = msg.id, expr = %msg.wire_expr), ret)]
    fn send_request(&self, msg: &mut Request) {
        match msg.payload {
            RequestBody::Query(_) => {
                self.route_query(msg);
            }
        }
    }

    #[tracing::instrument(level = "debug", skip(msg), fields(rid = msg.rid, expr = %msg.wire_expr), ret)]
    fn send_response(&self, msg: &mut Response) {
        route_send_response(&self.tables, &mut self.state.clone(), msg);
    }

    #[tracing::instrument(level = "debug", skip(msg), fields(rid = msg.rid), ret)]
    fn send_response_final(&self, msg: &mut ResponseFinal) {
        route_send_response_final(&self.tables, &mut self.state.clone(), msg.rid);
    }

    #[tracing::instrument(level = "debug", skip(self), fields(src = %self), ret)]
    fn send_close(&self) {
        let mut state = self.state.clone();
        state.task_controller.terminate_all(Duration::from_secs(10));
        finalize_pending_queries(&self.tables, &mut state);
        let mut declares = vec![];
        let ctrl_lock = zlock!(self.tables.ctrl_lock);
        finalize_pending_interests(&self.tables, &mut state, &mut |p, m| {
            declares.push((p.clone(), m))
        });
        let mut wtables = zwrite!(self.tables.tables);
        let tables = &mut *wtables;

        // NOTE: from here on the face accepts nothing (see `FaceState::is_closed`). Both locks
        // are held: a message that is processed under either of them was processed entirely
        // before this point, and what it registered is unregistered below.
        self.state.closed.store(true, Ordering::Release);

        let mut ctx = DispatcherContext {
            tables_lock: &self.tables,
            tables: &mut tables.data,
            src_face: &mut state,
            send_declare: &mut |p, m| declares.push((p.clone(), m)),
        };

        let hats = &mut tables.hats;
        let region = self.state.region;
        let src_fid = ctx.src_face.id;
        let mut local_mappings =
            std::mem::take(&mut get_mut_unchecked(ctx.src_face).local_mappings);

        let UnregisterFaceEntitiesResult {
            removed_subscribers,
            removed_queryables,
            removed_tokens,
        } = hats[region].unregister_face_entities(ctx.reborrow());

        for mut res in removed_subscribers {
            hats[region].disable_data_routes(&mut res);

            let mut remaining = hats
                .values_mut()
                .filter(|hat| hat.remote_subscribers_of(ctx.tables, &res).is_some())
                .collect_vec();

            if remaining.is_empty() {
                for hat in hats.values_mut() {
                    hat.unpropagate_subscriber(ctx.reborrow(), res.clone());
                }
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
                Resource::clean_without_examination(&mut res);
            } else {
                if let [last_owner] = &mut *remaining {
                    last_owner.unpropagate_last_non_owned_subscriber(ctx.reborrow(), res.clone())
                }
                // Other faces keep `res`: the context must not keep the closed face with it.
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
            }
        }

        for mut res in removed_queryables {
            hats[region].disable_query_routes(&mut res);

            let remaining = hats
                .iter()
                .filter_map(|(rgn, hat)| {
                    hat.remote_queryables_of(ctx.tables, &res)
                        .map(|info| (rgn, info))
                })
                .collect_vec();

            match &*remaining {
                [] => {
                    for hat in hats.values_mut() {
                        hat.unpropagate_queryable(ctx.reborrow(), res.clone());
                    }
                    get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
                    Resource::clean_without_examination(&mut res);
                }
                [(last_owner, _)] if last_owner != &region => hats[last_owner]
                    .unpropagate_last_non_owned_queryable(ctx.reborrow(), res.clone()),
                _ => {
                    for hat in hats.values_mut() {
                        let other_info = remaining
                            .iter()
                            .filter_map(|(region, info)| (region != &hat.region()).then_some(*info))
                            .reduce(merge_qabl_infos);

                        hat.propagate_queryable(ctx.reborrow(), res.clone(), other_info);
                    }
                }
            }
            if !remaining.is_empty() {
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
            }
        }

        for mut res in removed_tokens {
            let mut remaining = hats
                .values_mut()
                .filter(|hat| hat.remote_tokens_of(ctx.tables, &res))
                .collect_vec();

            if remaining.is_empty() {
                for hat in hats.values_mut() {
                    hat.unpropagate_token(ctx.reborrow(), res.clone());
                }
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
                Resource::clean_without_examination(&mut res);
            } else {
                if let [last_owner] = &mut *remaining {
                    last_owner.unpropagate_last_non_owned_token(ctx.reborrow(), res.clone())
                }
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
            }
        }

        for res in get_mut_unchecked(ctx.src_face).remote_mappings.values_mut() {
            get_mut_unchecked(res).face_ctxs.remove(&src_fid);
            Resource::clean_without_examination(res);
        }
        get_mut_unchecked(ctx.src_face).remote_mappings.clear();

        for res in local_mappings.values_mut() {
            get_mut_unchecked(res).face_ctxs.remove(&src_fid);
            Resource::clean_without_examination(res);
        }
        drop(local_mappings);

        for interest in get_mut_unchecked(ctx.src_face).local_interests.values_mut() {
            if let Some(mut res) = interest.res.take() {
                get_mut_unchecked(&mut res).face_ctxs.remove(&src_fid);
                Resource::clean_without_examination(&mut res);
            }
        }
        get_mut_unchecked(ctx.src_face).local_interests.clear();

        hats[region].close_face(ctx);

        tables.data.faces.remove(&src_fid);
        // the cleans above examined no candidate: one turn for the whole close
        Resource::examine_expr_id_candidates(&tables.data.root_res);

        drop(wtables);
        drop(ctrl_lock);
        for (p, m) in declares {
            m.with_mut(|m| p.send_declare(m));
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use zenoh_protocol::core::ExprId;

    use super::ExprIdAllocator;

    const MIN_AGE: Duration = Duration::from_secs(30);

    /// An allocator driven by a manual clock.
    struct Ids {
        ids: ExprIdAllocator,
        t0: Instant,
        now: Duration,
    }

    impl Ids {
        fn new() -> Self {
            Self {
                ids: ExprIdAllocator::default(),
                t0: Instant::now(),
                now: Duration::ZERO,
            }
        }

        fn exhausted() -> Self {
            let mut ids = Self::new();
            while ids.allocate(|_| false).is_some() {}
            ids
        }

        fn allocate(&mut self, in_use: impl Fn(ExprId) -> bool) -> Option<ExprId> {
            self.ids.allocate(in_use, self.t0 + self.now, MIN_AGE)
        }

        fn release(&mut self, id: ExprId) {
            self.ids.release(id, self.t0 + self.now);
        }

        fn advance(&mut self, by: Duration) {
            self.now += by;
        }
    }

    #[test]
    fn should_start_at_one() {
        let mut ids = Ids::new();

        let id = ids.allocate(|_| false);

        assert_eq!(id, Some(1));
    }

    #[test]
    fn should_hand_out_every_non_zero_id_once() {
        let mut ids = Ids::new();

        let count = std::iter::from_fn(|| ids.allocate(|_| false)).count();

        assert_eq!(count, usize::from(ExprId::MAX));
    }

    #[test]
    fn should_return_none_when_exhausted() {
        let mut ids = Ids::exhausted();

        let id = ids.allocate(|_| false);

        assert_eq!(id, None);
    }

    #[test]
    fn should_prefer_fresh_ids_over_released_ones() {
        let mut ids = Ids::new();
        let first = ids.allocate(|_| false).unwrap();
        ids.release(first);
        ids.advance(MIN_AGE);

        let next = ids.allocate(|_| false);

        assert_eq!(next, Some(first + 1));
    }

    #[test]
    fn should_reuse_released_ids_in_release_order() {
        let mut ids = Ids::exhausted();
        ids.release(7);
        ids.release(3);
        ids.advance(MIN_AGE);

        let reused = [ids.allocate(|_| false), ids.allocate(|_| false)];

        assert_eq!(reused, [Some(7), Some(3)]);
    }

    #[test]
    fn should_not_reuse_an_id_before_min_age_after_its_release() {
        let mut ids = Ids::exhausted();
        ids.release(7);
        ids.advance(MIN_AGE - Duration::from_millis(1));

        let id = ids.allocate(|_| false);

        assert_eq!(id, None);
    }

    #[test]
    fn should_reuse_an_id_once_min_age_has_passed_since_its_release() {
        let mut ids = Ids::exhausted();
        ids.release(7);
        ids.advance(MIN_AGE);

        let id = ids.allocate(|_| false);

        assert_eq!(id, Some(7));
    }

    #[test]
    fn should_reuse_an_aged_id_released_before_a_young_one() {
        let mut ids = Ids::exhausted();
        ids.release(7);
        ids.advance(MIN_AGE);
        ids.release(3);

        let reused = [ids.allocate(|_| false), ids.allocate(|_| false)];

        assert_eq!(reused, [Some(7), None]);
    }

    #[test]
    fn should_hand_out_an_aged_id_the_peer_held_once_it_is_free() {
        let mut ids = Ids::exhausted();
        ids.release(7);
        ids.release(3);
        ids.advance(MIN_AGE);
        assert_eq!(ids.allocate(|id| id == 7), Some(3));

        let id = ids.allocate(|_| false);

        assert_eq!(id, Some(7));
    }

    #[test]
    fn should_skip_ids_in_use() {
        let mut ids = Ids::new();

        let id = ids.allocate(|id| id < 5);

        assert_eq!(id, Some(5));
    }

    #[test]
    fn should_hand_out_a_skipped_id_once_it_is_free() {
        let mut ids = Ids::new();
        ids.allocate(|id| id == 1);
        while ids.allocate(|id| id == 1).is_some() {}

        let id = ids.allocate(|_| false);

        assert_eq!(id, Some(1));
    }
}
