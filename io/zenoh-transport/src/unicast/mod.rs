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
pub mod authentication;
pub mod establishment;
pub(crate) mod link;
pub(crate) mod lowlatency;
pub(crate) mod manager;
#[cfg(feature = "test")]
pub mod test_helpers;
pub(crate) mod transport_unicast_inner;
pub(crate) mod universal;

use std::{
    fmt,
    sync::{Arc, Weak},
};

#[cfg(feature = "transport_multilink")]
use establishment::ext::auth::ZPublicKey;
pub use manager::*;
pub use universal::handover::{
    HandoverStatus, RequestLifetime, Rules as HandoverRules, RulesStatus as HandoverRulesStatus,
    Undelivered, UndeliveredReason, QUERY_EXPIRED, QUERY_NOT_DELIVERED, REPLIES_DROPPED,
};
use zenoh_core::zcondfeat;
use zenoh_link::Link;
use zenoh_protocol::{
    core::{Bits, Bound, RegionName, WhatAmI, ZenohIdProto},
    network::NetworkMessageMut,
    transport::{close, init::ext::PatchType, TransportSn},
};
use zenoh_result::{zerror, ZResult};

use self::transport_unicast_inner::TransportUnicastTrait;
use super::{TransportPeer, TransportPeerEventHandler};
#[cfg(feature = "shared-memory")]
use crate::common::shm::interop::TransportShmConfig;
use crate::unicast::authentication::TransportAuthId;
#[cfg(feature = "auth_usrpwd")]
use crate::unicast::establishment::ext::auth::UsrPwdId;

/*************************************/
/*        TRANSPORT UNICAST          */
/*************************************/
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TransportConfigUnicast {
    pub(crate) zid: ZenohIdProto,
    pub(crate) whatami: WhatAmI,
    pub(crate) region_name: Option<RegionName>,
    pub(crate) bound: Option<Bound>,
    pub(crate) sn_resolution: Bits,
    pub(crate) tx_initial_sn: TransportSn,
    pub(crate) is_qos: bool,
    #[cfg(feature = "transport_multilink")]
    pub(crate) multilink: Option<ZPublicKey>,
    #[cfg(feature = "shared-memory")]
    pub(crate) shm: Option<TransportShmConfig>,
    pub(crate) is_lowlatency: bool,
    #[cfg(feature = "auth_usrpwd")]
    pub(crate) auth_id: UsrPwdId,
    pub(crate) patch: PatchType,
}

/// [`TransportUnicast`] is the transport handler returned
/// when opening a new unicast transport
#[derive(Clone)]
pub struct TransportUnicast(Weak<dyn TransportUnicastTrait>);

impl TransportUnicast {
    #[inline(always)]
    pub(super) fn get_inner(&self) -> ZResult<Arc<dyn TransportUnicastTrait>> {
        self.0
            .upgrade()
            .ok_or_else(|| zerror!("Transport unicast closed").into())
    }

    #[inline(always)]
    pub fn get_zid(&self) -> ZResult<ZenohIdProto> {
        let transport = self.get_inner()?;
        Ok(transport.get_zid())
    }

    #[inline(always)]
    pub fn get_whatami(&self) -> ZResult<WhatAmI> {
        let transport = self.get_inner()?;
        Ok(transport.get_whatami())
    }

    #[inline(always)]
    pub fn get_bound(&self) -> ZResult<Option<Bound>> {
        let transport = self.get_inner()?;
        Ok(transport.get_bound())
    }

    #[cfg(feature = "shared-memory")]
    #[inline(always)]
    pub fn is_shm(&self) -> ZResult<bool> {
        let transport = self.get_inner()?;
        Ok(transport.is_shm())
    }

    #[inline(always)]
    pub fn get_callback(&self) -> ZResult<Option<Arc<dyn TransportPeerEventHandler>>> {
        let transport = self.get_inner()?;
        Ok(transport.get_callback())
    }

    pub fn get_peer(&self) -> ZResult<TransportPeer> {
        let transport = self.get_inner()?;
        let tp = TransportPeer {
            zid: transport.get_zid(),
            whatami: transport.get_whatami(),
            links: transport.get_links(),
            is_qos: transport.is_qos(),
            #[cfg(feature = "shared-memory")]
            is_shm: transport.is_shm(),
            region_name: transport.region_name(),
        };
        Ok(tp)
    }

    #[inline(always)]
    pub fn get_links(&self) -> ZResult<Vec<Link>> {
        let transport = self.get_inner()?;
        Ok(transport.get_links())
    }

    pub fn get_auth_ids(&self) -> ZResult<TransportAuthId> {
        let transport = self.get_inner()?;
        Ok(transport.get_auth_ids())
    }

    #[inline(always)]
    pub fn schedule(&self, message: NetworkMessageMut) -> ZResult<bool> {
        let transport = self.get_inner()?;
        transport.schedule(message)
    }

    /// What the owned sender of this transport holds and has done. `None` when no hand-over
    /// rule selects its link.
    pub fn get_handover_status(&self) -> ZResult<Option<HandoverStatus>> {
        let transport = self.get_inner()?;
        Ok(transport.handover_status())
    }

    /// True when this transport owns its messages: a hand-over rule selects its link, and
    /// what is scheduled may wait in its sender while the link is slow. It is decided when
    /// the first link of the transport is added, before the transport is announced to its
    /// handler, and does not change.
    ///
    /// A message that waits can outlive what it refers to at the peer. The sender keeps the
    /// order between the uses of a key expression id that this node declared and the
    /// undeclaration of that id; it knows nothing of the ids that the peer declared, which
    /// the peer retires when it likes. Whoever writes messages for such a transport refers to
    /// its own ids or to full key expressions only.
    pub fn holds_messages(&self) -> ZResult<bool> {
        let transport = self.get_inner()?;
        Ok(transport.holds_messages())
    }

    /// Schedules a query with the end of its routing branch. A transport that owns its
    /// messages does not start the query at or after that instant, and reports it through
    /// [`TransportPeerEventHandler::handle_undelivered`](crate::TransportPeerEventHandler)
    /// when it is not sent. On other transports this is [`TransportUnicast::schedule`].
    #[inline(always)]
    pub fn schedule_request(
        &self,
        message: NetworkMessageMut,
        lifetime: &RequestLifetime,
    ) -> ZResult<bool> {
        let transport = self.get_inner()?;
        transport.schedule_request(message, lifetime)
    }

    /// For a handler that is about to end the pending queries of this transport, while the
    /// transport may still be running: no query is started from here on, and the queries that
    /// the transport took and did not start are returned, with those that it had not yet
    /// reported through
    /// [`TransportPeerEventHandler::handle_undelivered`](crate::TransportPeerEventHandler).
    /// A query that is not returned had started: it may execute.
    ///
    /// Never waits for the link or for a task of the transport. Empty on a transport that
    /// does not own its messages.
    pub fn stop_requests(&self) -> ZResult<Vec<Undelivered>> {
        let transport = self.get_inner()?;
        Ok(transport.stop_requests())
    }

    #[inline(always)]
    pub async fn close(&self) -> ZResult<()> {
        // Return Ok if the transport has already been closed
        match self.get_inner() {
            Ok(transport) => transport.close(close::reason::GENERIC).await,
            Err(_) => Ok(()),
        }
    }

    /// Close a specific link within this transport.
    ///
    /// If the transport has multiple links (multilink), only the specified
    /// link is closed and the transport remains alive. If this is the last
    /// link, the entire transport is closed.
    ///
    /// # Example
    /// ```no_run
    /// # async fn example(transport: zenoh_transport::unicast::TransportUnicast) {
    /// // Close a specific link while keeping the transport alive
    /// let links = transport.get_links().unwrap();
    /// if links.len() > 1 {
    ///     transport.close_link(links[0].clone()).await.unwrap();
    /// }
    /// # }
    /// ```
    #[inline(always)]
    pub async fn close_link(&self, link: Link) -> ZResult<()> {
        let transport = self.get_inner()?;
        transport.close_link(link).await
    }

    /// Returns the transport stats, or an error if the transport is closed.
    ///
    /// Warning: returning an error prevents interceptors to initialize;
    /// if the error changes in the future, updating interceptors may be necessary.
    #[cfg(feature = "stats")]
    pub fn get_stats(&self) -> ZResult<zenoh_stats::TransportStats> {
        Ok(self.get_inner()?.stats())
    }
}

impl From<&Arc<dyn TransportUnicastTrait>> for TransportUnicast {
    fn from(link: &Arc<dyn TransportUnicastTrait>) -> TransportUnicast {
        TransportUnicast(Arc::downgrade(link))
    }
}

impl Eq for TransportUnicast {}

impl PartialEq for TransportUnicast {
    fn eq(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.0, &other.0)
    }
}

impl fmt::Debug for TransportUnicast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.get_inner() {
            Ok(transport) => {
                let is_shm = zcondfeat!("shared-memory", transport.is_shm(), false);

                transport
                    .add_debug_fields(
                        f.debug_struct("Transport Unicast")
                            .field("zid", &transport.get_zid())
                            .field("whatami", &transport.get_whatami())
                            .field("is_qos", &transport.is_qos())
                            .field("is_shm", &is_shm)
                            .field("links", &transport.get_links()),
                    )
                    .finish()
            }
            Err(e) => {
                write!(f, "{e}")
            }
        }
    }
}
