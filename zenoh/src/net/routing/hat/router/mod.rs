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

//! ⚠️ WARNING ⚠️
//!
//! This module is intended for Zenoh's internal use.
//!
//! [Click here for Zenoh's documentation](https://docs.rs/zenoh/latest/zenoh)
use std::{
    any::Any,
    collections::{HashMap, HashSet},
    fmt::Debug,
    iter, mem,
    sync::Arc,
};

use itertools::Itertools;
use zenoh_config::{unwrap_or_default, ModeDependent, WhatAmI};
use zenoh_keyexpr::keyexpr;
use zenoh_protocol::{
    common::ZExtBody,
    core::{Region, ZenohIdProto},
    network::{declare::queryable::ext::QueryableInfoType, oam::id::OAM_LINKSTATE, Oam},
};
use zenoh_result::ZResult;
use zenoh_sync::get_mut_unchecked;
use zenoh_task::TerminatableTask;
use zenoh_transport::unicast::TransportUnicast;

use super::{
    super::dispatcher::{
        face::FaceState,
        tables::{NodeId, Resource, TablesData, TablesLock},
    },
    HatBaseTrait, HatTrait,
};
use crate::net::{
    codec::Zenoh080Routing,
    protocol::{
        linkstate::{link_weights_from_config, LinkStateList},
        network::{LinkId, Network},
        ROUTERS_NET_NAME,
    },
    routing::{
        dispatcher::{queries::merge_qabl_infos, region::RegionMap},
        gateway::{DefaultRoute, DEFAULT_NODE_ID},
        hat::{
            DispatcherContext, Remote, UnregisterFaceEntitiesResult, TREES_COMPUTATION_DELAY_MS,
        },
    },
    runtime::Runtime,
};

mod interests;
mod pubsub;
mod queries;
mod token;

use crate::net::{common::AutoConnect, protocol::network::SuccessorEntry};

struct TreesComputationWorker {
    _task: TerminatableTask,
    tx: flume::Sender<Arc<TablesLock>>,
}

impl TreesComputationWorker {
    fn new(region: Region) -> Self {
        let (tx, rx) = flume::bounded::<Arc<TablesLock>>(1);
        let task = TerminatableTask::spawn_abortable(zenoh_runtime::ZRuntime::Net, async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(
                    *TREES_COMPUTATION_DELAY_MS,
                ))
                .await;

                if let Ok(tables_ref) = rx.recv_async().await {
                    let mut wtables = zwrite!(tables_ref.tables);
                    let tables = &mut *wtables;

                    tables.hats[region]
                        .as_any_mut()
                        .downcast_mut::<Hat>()
                        .unwrap()
                        .do_compute_trees(&mut tables.data);
                }
            }
        });
        Self { _task: task, tx }
    }
}

pub(crate) struct Hat {
    region: Region,
    router_subs: HashSet<Arc<Resource>>,
    /// All tokens declared by routers in the network.
    router_tokens: HashSet<Arc<Resource>>,
    router_qabls: HashSet<Arc<Resource>>,
    routers_net: Option<Network>,
    routers_trees_worker: TreesComputationWorker,
    /// The key expressions that are also routed towards the gateway of this region, without a
    /// matching declaration (`gateway.north.default_route`). Only set on the hat of the north
    /// region, and `None` by default.
    default_route: Option<Arc<DefaultRoute>>,
    /// The default gateway this node last logged: `None` before the first routing trees,
    /// `Some(None)` when it had none it could reach. Only kept with a default route.
    default_gateway: Option<Option<ZenohIdProto>>,
    #[cfg(test)]
    disable_async_tree_computation: bool,
    /// Tests only: never compute trees on topology changes; the test runs
    /// [`Hat::compute_trees_now`] itself.
    #[cfg(test)]
    manual_tree_computation: bool,
    /// Tests only: list queryables as a router did before the fix in `unregister_queryable`,
    /// to test a router of an earlier build next to routers of this one.
    #[cfg(test)]
    without_queryable_list_fix: bool,
}

impl Debug for Hat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.region)
    }
}

impl Hat {
    pub(crate) fn new(region: Region) -> Self {
        Self {
            region,
            router_subs: HashSet::new(),
            router_qabls: HashSet::new(),
            router_tokens: HashSet::new(),
            routers_net: None,
            routers_trees_worker: TreesComputationWorker::new(region),
            default_route: None,
            default_gateway: None,
            #[cfg(test)]
            disable_async_tree_computation: false,
            #[cfg(test)]
            manual_tree_computation: false,
            #[cfg(test)]
            without_queryable_list_fix: false,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_disable_async_tree_computation(&mut self, value: bool) {
        self.disable_async_tree_computation = value;
    }

    #[cfg(all(test, feature = "test"))]
    pub(crate) fn set_manual_tree_computation(&mut self, value: bool) {
        self.manual_tree_computation = value;
    }

    #[cfg(all(test, feature = "test"))]
    pub(crate) fn set_without_queryable_list_fix(&mut self, value: bool) {
        self.without_queryable_list_fix = value;
    }

    #[cfg(all(test, feature = "test"))]
    pub(crate) fn compute_trees_now(&mut self, tables: &mut TablesData) {
        self.do_compute_trees(tables);
    }

    pub(crate) fn set_default_route(&mut self, default_route: Arc<DefaultRoute>) {
        debug_assert!(self.region.bound().is_north());
        self.default_route = Some(default_route);
    }

    /// The face towards the default gateway of this region, and the source node to send with,
    /// for a publication or a query on `key_expr` that comes from `src_region` (from the node
    /// `node_id` if it is this region).
    ///
    /// A message that is eligible to the default route (`gateway.north.default_route`) is sent
    /// towards the gateway in addition to its declared destinations: the gateway may know
    /// destinations that nobody declared in this region.
    ///
    /// + The default gateway is the gateway of the region with the greatest ZID. This is the
    ///   one the inter-region filter lets forward what comes from this region.
    /// + The direction is the one of the routing tree of `source`, as for a subscriber of the
    ///   gateway: a router on the way forwards the message iff it has the same default route.
    /// + A message whose source is the default gateway does not go back to it.
    ///
    /// Returns `None` if there is no default route (the default), if `key_expr` is not
    /// eligible, and if there is no gateway or no tree yet.
    pub(super) fn default_route_face<'t>(
        &self,
        tables: &'t TablesData,
        key_expr: &keyexpr,
        src_region: &Region,
        node_id: NodeId,
    ) -> Option<(&'t Arc<FaceState>, NodeId)> {
        let default_route = self.default_route.as_ref()?;
        if !default_route.is_eligible(key_expr) {
            return None;
        }
        let net = self.net();
        let source = if *src_region == self.region {
            node_id
        } else {
            net.idx.index() as NodeId
        };
        let gateway = Self::default_gateway_of(net)?;
        if gateway.index() == source as usize {
            return None;
        }
        let direction = (*net
            .trees
            .get(source as usize)?
            .directions
            .get(gateway.index())?)?;
        if !net.graph.contains_node(direction) {
            return None;
        }
        Some((self.face(tables, &net.graph[direction].zid)?, source))
    }

    /// The default gateway of the region: the one with the greatest ZID among the nodes that
    /// announce themselves as gateways, this node excluded. Whether that gateway has a north
    /// remote of its own is not known in this region and plays no part.
    fn default_gateway_of(net: &Network) -> Option<petgraph::graph::NodeIndex> {
        net.graph
            .node_indices()
            .filter(|idx| net.graph[*idx].is_gateway && *idx != net.idx)
            .max_by_key(|idx| net.graph[*idx].zid)
    }

    pub(crate) fn default_route(&self) -> Option<&Arc<DefaultRoute>> {
        self.default_route.as_ref()
    }

    /// The default gateway, if this node has a next hop towards it for what it sends itself or
    /// forwards from another region.
    pub(crate) fn reachable_default_gateway(&self) -> Option<ZenohIdProto> {
        let net = self.routers_net.as_ref()?;
        let gateway = Self::default_gateway_of(net)?;
        let direction = (*net
            .trees
            .get(net.idx.index())?
            .directions
            .get(gateway.index())?)?;
        net.graph
            .contains_node(direction)
            .then(|| net.graph[gateway].zid)
    }

    /// Logs the default gateway when it changes: nothing else tells that the eligible
    /// publications and queries of this node are dropped for lack of a gateway.
    fn note_default_gateway(&mut self) {
        if self.default_route.is_none() {
            return;
        }
        let gateway = self.reachable_default_gateway();
        if self.default_gateway == Some(gateway) {
            return;
        }
        match gateway {
            Some(zid) => tracing::info!(
                "Default route: publications and queries on eligible key expressions are \
                 also sent towards the gateway {zid}"
            ),
            None => tracing::warn!(
                "Default route: no gateway can be reached in the north region of this node. \
                 Publications and queries on eligible key expressions only reach the \
                 destinations declared in this region"
            ),
        }
        self.default_gateway = Some(gateway);
    }

    pub(crate) fn net(&self) -> &Network {
        self.routers_net
            .as_ref()
            .expect("router Network should be initialized")
    }

    pub(crate) fn net_mut(&mut self) -> &mut Network {
        self.routers_net
            .as_mut()
            .expect("router Network should be initialized")
    }

    pub(self) fn res_hat<'r>(&self, res: &'r Resource) -> &'r HatContext {
        res.context().hats[self.region].ctx.downcast_ref().unwrap()
    }

    pub(self) fn res_hat_mut<'r>(&self, res: &'r mut Arc<Resource>) -> &'r mut HatContext {
        get_mut_unchecked(res).context_mut().hats[self.region]
            .ctx
            .downcast_mut()
            .unwrap()
    }

    pub(self) fn face_hat<'f>(&self, face_state: &'f FaceState) -> &'f HatFace {
        face_state.hats[self.region].downcast_ref().unwrap()
    }

    pub(self) fn face_hat_mut<'f>(&self, face_state: &'f mut Arc<FaceState>) -> &'f mut HatFace {
        get_mut_unchecked(face_state).hats[self.region]
            .downcast_mut()
            .unwrap()
    }

    pub(crate) fn face<'t>(
        &self,
        tables: &'t TablesData,
        zid: &ZenohIdProto,
    ) -> Option<&'t Arc<FaceState>> {
        tables.faces.values().find(|face| face.zid == *zid)
    }

    fn compute_trees_async(&self, tables_ref: Arc<TablesLock>) {
        tracing::trace!("Schedule trees computation");
        if let Err(err) = self.routers_trees_worker.tx.try_send(tables_ref) {
            tracing::trace!(%err, "Failed to schedule routing tree computation");
        }
    }

    fn compute_trees(&mut self, ctx: DispatcherContext) {
        #[cfg(test)]
        {
            if self.manual_tree_computation {
                tracing::trace!("Trees computation left to the test");
            } else if self.disable_async_tree_computation {
                self.do_compute_trees(ctx.tables);
            } else {
                self.compute_trees_async(ctx.tables_lock.clone());
            }
        }

        #[cfg(not(test))]
        self.compute_trees_async(ctx.tables_lock.clone());
    }

    fn do_compute_trees(&mut self, tables: &mut TablesData) {
        tracing::trace!("Compute trees");
        let new_children = self.net_mut().compute_trees();
        tracing::trace!("Compute routes");
        self.pubsub_tree_change(tables, &new_children);
        self.queries_tree_change(tables, &new_children);
        self.token_tree_change(tables, &new_children);
        self.disable_all_routes(tables);
        self.note_default_gateway();
    }

    fn get_router(&self, face: &FaceState, nodeid: NodeId) -> Option<ZenohIdProto> {
        match self
            .routers_net
            .as_ref()
            .unwrap()
            .get_link(self.face_hat(face).link_id)
        {
            Some(link) => match link.get_zid(&(nodeid as u64)) {
                Some(router) => Some(*router),
                None => {
                    tracing::error!(
                        "Received router declaration with unknown routing context id {}",
                        nodeid
                    );
                    None
                }
            },
            None => {
                tracing::error!(
                    "Could not find corresponding link in routers network for {}",
                    face
                );
                None
            }
        }
    }

    /// Forgets the entities of `removed_routers`, and returns the resources that this region no
    /// longer owns: those that lost their last entity of a router other than this one (`zid`).
    ///
    /// The entity of this router itself, if there is one, is its copy of an entity that another
    /// region owns (see the `propagate_*` methods). It does not make this region an owner (see
    /// the `remote_*_of` methods), and it stays. With the resources returned, the dispatcher
    /// takes back what this router gave the other regions on behalf of this one, as it does
    /// after an undeclaration.
    fn unregister_router_entities(
        &mut self,
        zid: &ZenohIdProto,
        removed_routers: HashSet<ZenohIdProto>,
    ) -> UnregisterFaceEntitiesResult {
        let mut removed_subscribers = HashSet::new();
        for mut res in self.router_subs.iter().cloned().collect_vec() {
            let subs = &mut self.res_hat_mut(&mut res).router_subs;
            let len = subs.len();
            subs.retain(|router| !removed_routers.contains(router));
            if subs.len() == len || subs.iter().any(|router| router != zid) {
                continue;
            }

            if subs.is_empty() {
                self.router_subs.retain(|r| !Arc::ptr_eq(r, &res));
            }
            removed_subscribers.insert(res);
        }

        let mut removed_queryables = HashSet::new();
        for mut res in self.router_qabls.iter().cloned().collect_vec() {
            let qabls = &mut self.res_hat_mut(&mut res).router_qabls;
            let len = qabls.len();
            qabls.retain(|router, _| !removed_routers.contains(router));
            if qabls.len() == len || qabls.keys().any(|router| router != zid) {
                continue;
            }

            if qabls.is_empty() {
                self.router_qabls.retain(|r| !Arc::ptr_eq(r, &res));
            }
            removed_queryables.insert(res);
        }

        let mut removed_tokens = HashSet::new();
        for mut res in self.router_tokens.iter().cloned().collect_vec() {
            let tokens = &mut self.res_hat_mut(&mut res).router_tokens;
            let len = tokens.len();
            tokens.retain(|router| !removed_routers.contains(router));
            if tokens.len() == len || tokens.iter().any(|router| router != zid) {
                continue;
            }

            if tokens.is_empty() {
                self.router_tokens.retain(|r| !Arc::ptr_eq(r, &res));
            }
            removed_tokens.insert(res);
        }

        UnregisterFaceEntitiesResult {
            removed_queryables,
            removed_subscribers,
            removed_tokens,
        }
    }
}

impl HatBaseTrait for Hat {
    fn init(&mut self, tables: &mut TablesData, runtime: Runtime) -> ZResult<()> {
        let config_guard = runtime.config().lock();
        let config = &config_guard;
        let whatami = config.mode();
        let gossip = unwrap_or_default!(config.scouting().gossip().enabled());
        let gossip_multihop = unwrap_or_default!(config.scouting().gossip().multihop());
        let gossip_target = *unwrap_or_default!(config.scouting().gossip().target().get(whatami));
        if gossip_target.matches(WhatAmI::Client) {
            bail!("\"client\" is not allowed as gossip target")
        }
        let autoconnect = if gossip {
            AutoConnect::gossip(config, whatami, runtime.zid().into())
        } else {
            AutoConnect::disabled()
        };

        let router_link_weights = config
            .routing()
            .router()
            .linkstate()
            .transport_weights()
            .clone();
        drop(config_guard);

        self.routers_net = Some(Network::new(
            ROUTERS_NET_NAME.to_string(),
            tables.zid,
            runtime.clone(),
            true,
            gossip,
            gossip_multihop,
            gossip_target,
            autoconnect,
            link_weights_from_config(router_link_weights, ROUTERS_NET_NAME)?,
            self.region().bound(),
        ));
        Ok(())
    }

    fn new_face(&self) -> Box<dyn Any + Send + Sync> {
        Box::new(HatFace::new())
    }

    fn new_resource(&self) -> Box<dyn Any + Send + Sync> {
        Box::new(HatContext::new())
    }

    fn new_remote(&self, face: &Arc<FaceState>, nid: NodeId) -> Option<Remote> {
        self.get_router(face, nid).map(|zid| Remote(Box::new(zid)))
    }

    fn new_local_face(
        &mut self,
        _ctx: DispatcherContext,
        _tables_ref: &Arc<TablesLock>,
    ) -> ZResult<()> {
        bail!("Local sessions should not be bound to router hats");
    }

    #[tracing::instrument(level = "debug", skip(ctx, transport, _other_hats), fields(src = %ctx.src_face), ret)]
    fn new_transport_unicast_face(
        &mut self,
        ctx: DispatcherContext,
        transport: &TransportUnicast,
        _other_hats: RegionMap<&dyn HatTrait>,
    ) -> ZResult<()> {
        debug_assert!(self.owns(ctx.src_face));

        let link_id = self.net_mut().add_link(transport.clone());
        self.face_hat_mut(ctx.src_face).link_id = link_id;

        self.compute_trees(ctx);

        Ok(())
    }

    fn close_face(&mut self, ctx: DispatcherContext) {
        debug_assert!(self.owns(ctx.src_face));

        self.net_mut().remove_link(&ctx.src_face.zid);
        self.compute_trees(ctx);
    }

    #[tracing::instrument(level = "debug", skip(ctx, other_hats), ret)]
    fn handle_oam(
        &mut self,
        mut ctx: DispatcherContext,
        oam: &mut Oam,
        other_hats: RegionMap<&mut dyn HatTrait>,
    ) -> ZResult<()> {
        if oam.id == OAM_LINKSTATE {
            debug_assert_implies!(
                !ctx.src_face.whatami.is_router(),
                ctx.src_face.remote_bound.is_south()
            );

            if let ZExtBody::ZBuf(buf) = mem::take(&mut oam.body) {
                use zenoh_buffers::reader::HasReader;
                use zenoh_codec::RCodec;
                let codec = Zenoh080Routing::new();
                let mut reader = buf.reader();
                let Ok(list): Result<LinkStateList, _> = codec.read(&mut reader) else {
                    bail!("failed to decode link state");
                };

                tracing::trace!(linkstate = ?list);

                let removed_routers = self
                    .net_mut()
                    .link_states(list.link_states, ctx.src_face.zid)
                    .removed_nodes
                    .into_iter()
                    .map(|(_, zid)| zid)
                    .collect();

                let UnregisterFaceEntitiesResult {
                    removed_subscribers,
                    removed_queryables,
                    removed_tokens,
                } = self.unregister_router_entities(&ctx.tables.zid, removed_routers);

                let region = self.region();

                let mut hats = other_hats
                    .into_iter()
                    .chain(iter::once((self.region, self as &mut dyn HatTrait)))
                    .collect::<RegionMap<_>>();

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
                        Resource::clean_without_examination(&mut res);
                    } else if let [last_owner] = &mut *remaining {
                        last_owner
                            .unpropagate_last_non_owned_subscriber(ctx.reborrow(), res.clone())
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
                            Resource::clean_without_examination(&mut res);
                        }
                        [(last_owner, _)] => hats[last_owner]
                            .unpropagate_last_non_owned_queryable(ctx.reborrow(), res.clone()),
                        _ => {
                            for hat in hats.values_mut() {
                                let other_info = remaining
                                    .iter()
                                    .filter_map(|(region, info)| {
                                        (region != &hat.region()).then_some(*info)
                                    })
                                    .reduce(merge_qabl_infos);

                                hat.propagate_queryable(ctx.reborrow(), res.clone(), other_info);
                            }
                        }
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
                        Resource::clean_without_examination(&mut res);
                    } else if let [last_owner] = &mut *remaining {
                        last_owner.unpropagate_last_non_owned_token(ctx.reborrow(), res.clone())
                    }
                }

                // the cleans above examined no candidate: one turn for the whole removal
                Resource::examine_expr_id_candidates(&ctx.tables.root_res);

                hats[region]
                    .as_any_mut()
                    .downcast_mut::<Self>()
                    .unwrap()
                    .compute_trees(ctx);
            }
        }

        Ok(())
    }

    #[inline]
    fn map_routing_context(&self, _tables: &TablesData, face: &FaceState, nid: NodeId) -> NodeId {
        if self.owns(face) {
            self.net()
                .get_local_context(nid, self.face_hat(face).link_id)
        } else {
            DEFAULT_NODE_ID
        }
    }

    fn info(&self) -> String {
        self.net().dot()
    }

    fn update_from_config(
        &mut self,
        tables_ref: &Arc<TablesLock>,
        runtime: &Runtime,
    ) -> ZResult<()> {
        let config = runtime.config().lock();
        let router_link_weights = link_weights_from_config(
            config
                .routing()
                .router()
                .linkstate()
                .transport_weights()
                .clone(),
            ROUTERS_NET_NAME,
        )?;
        drop(config);
        if let Some(net) = self.routers_net.as_mut() {
            if net.update_link_weights(router_link_weights) {
                self.compute_trees_async(tables_ref.clone());
            }
        }
        Ok(())
    }

    fn links_info(&self) -> HashMap<ZenohIdProto, crate::net::protocol::linkstate::LinkInfo> {
        if let Some(net) = &self.routers_net {
            net.links_info()
        } else {
            HashMap::new()
        }
    }

    fn route_successor(&self, src: ZenohIdProto, dst: ZenohIdProto) -> Option<ZenohIdProto> {
        self.net().route_successor(src, dst)
    }

    fn route_successors(&self) -> Vec<SuccessorEntry> {
        self.net().route_successors()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn mode(&self) -> WhatAmI {
        WhatAmI::Router
    }

    fn region(&self) -> Region {
        self.region
    }

    fn remote_node_id_to_zid(&self, src: &FaceState, node_id: NodeId) -> Option<ZenohIdProto> {
        self.get_router(src, node_id)
    }

    #[tracing::instrument(level = "trace", skip(_tables), ret)]
    fn gateways_of(&self, _tables: &TablesData, zid: &ZenohIdProto) -> Option<Vec<ZenohIdProto>> {
        debug_assert!(self.region().bound().is_south());

        let node = self.net().graph.node_weights().find(|n| &n.zid == zid)?;

        let gwys = self
            .net()
            .graph
            .node_weights()
            .filter_map(|n| (n.is_gateway && node.links.contains_key(&n.zid)).then_some(n.zid))
            .collect_vec();

        Some(gwys)
    }

    #[tracing::instrument(level = "trace", skip(_tables), ret)]
    fn gateways(&self, _tables: &TablesData) -> Option<Vec<ZenohIdProto>> {
        debug_assert!(self.region().bound().is_south());

        let gwys = self
            .net()
            .graph
            .node_weights()
            .filter_map(|n| n.is_gateway.then_some(n.zid))
            .collect();

        Some(gwys)
    }
}

struct HatContext {
    router_subs: HashSet<ZenohIdProto>,
    router_qabls: HashMap<ZenohIdProto, QueryableInfoType>,
    /// Routers that have declared a token on the given resource.
    router_tokens: HashSet<ZenohIdProto>,
}

impl HatContext {
    fn new() -> Self {
        Self {
            router_subs: HashSet::new(),
            router_qabls: HashMap::new(),
            router_tokens: HashSet::new(),
        }
    }
}

struct HatFace {
    link_id: LinkId,
}

impl HatFace {
    fn new() -> Self {
        Self {
            link_id: LinkId::default(),
        }
    }
}

impl HatTrait for Hat {
    fn unregister_face_entities(&mut self, ctx: DispatcherContext) -> UnregisterFaceEntitiesResult {
        let removed_routers = self
            // NOTE: a &mut is not taken here and the link graph is not yet modified.
            .net()
            .find_disconnected_nodes_after_removing_link(&ctx.src_face.zid)
            .into_iter()
            .map(|(_, node)| node)
            .collect::<HashSet<_>>();

        self.unregister_router_entities(&ctx.tables.zid, removed_routers)
    }
}
