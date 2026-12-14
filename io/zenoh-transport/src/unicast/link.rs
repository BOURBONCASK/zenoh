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
use std::{fmt, sync::Arc};

use zenoh_buffers::{BBuf, ZSlice, ZSliceBuffer};
use zenoh_core::zcondfeat;
use zenoh_link::{Link, LinkUnicast};
use zenoh_protocol::{
    core::{Priority, PriorityRange, Reliability},
    transport::{BatchSize, Close, OpenAck, TransportMessage},
};
use zenoh_result::{zerror, ZResult};

use crate::common::batch::{BatchConfig, Decode, Encode, Finalize, RBatch, WBatch};
#[cfg(feature = "shared-memory")]
use crate::{
    common::shm::interop::LinkShmHandoffConfig,
    unicast::establishment::ext::shm::handoff::{RxHandoffChannel, TxHandoffStorage},
};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum TransportLinkUnicastDirection {
    Inbound,
    Outbound,
}

#[derive(Clone, Debug)]
pub(crate) struct TransportLinkUnicastConfig {
    // Inbound / outbound
    pub(crate) direction: TransportLinkUnicastDirection,
    pub(crate) batch: BatchConfig,
    pub(crate) priorities: Option<PriorityRange>,
    pub(crate) reliability: Option<Reliability>,
}

#[cfg(feature = "shared-memory")]
#[derive(Debug, Clone)]
pub(crate) struct TransportLinkShmHandoff {
    pub(crate) tx: TxHandoffStorage,
    pub(crate) rx: Arc<RxHandoffChannel>,
}

#[cfg(feature = "shared-memory")]
impl From<LinkShmHandoffConfig> for TransportLinkShmHandoff {
    fn from(value: LinkShmHandoffConfig) -> Self {
        Self {
            tx: value.tx.into(),
            rx: Arc::new(value.rx),
        }
    }
}

#[derive(Clone)]
pub(crate) struct TransportLinkUnicast {
    pub(crate) link: LinkUnicast,
    pub(crate) config: TransportLinkUnicastConfig,
    #[cfg(feature = "shared-memory")]
    pub(crate) shm_handoff: Box<TransportLinkShmHandoff>,
}

impl TransportLinkUnicast {
    pub(crate) fn new(
        link: LinkUnicast,
        config: TransportLinkUnicastConfig,
        #[cfg(feature = "shared-memory")] shm_handoff: TransportLinkShmHandoff,
    ) -> Self {
        Self::init(
            link,
            config,
            #[cfg(feature = "shared-memory")]
            shm_handoff,
        )
    }

    pub(crate) fn reconfigure(
        self,
        new_config: TransportLinkUnicastConfig,
        #[cfg(feature = "shared-memory")] shm_handoff: TransportLinkShmHandoff,
    ) -> Self {
        #[cfg(not(feature = "shared-memory"))]
        tracing::debug!("Link {:?}: reconfiguring to {:?}", self, new_config);
        #[cfg(feature = "shared-memory")]
        tracing::debug!(
            "Link {:?}: reconfiguring to {:?}, handoff: {:?}",
            self,
            new_config,
            shm_handoff
        );
        Self::init(
            self.link,
            new_config,
            #[cfg(feature = "shared-memory")]
            shm_handoff,
        )
    }

    fn init(
        link: LinkUnicast,
        mut config: TransportLinkUnicastConfig,

        #[cfg(feature = "shared-memory")] shm_handoff: TransportLinkShmHandoff,
    ) -> Self {
        config.batch.mtu = link.get_mtu().min(config.batch.mtu);
        Self {
            link,
            config,
            #[cfg(feature = "shared-memory")]
            shm_handoff: Box::new(shm_handoff),
        }
    }

    pub(crate) fn link(&self) -> Link {
        Link::new_unicast(
            &self.link,
            self.config.priorities.clone(),
            self.config.reliability,
        )
    }

    pub(crate) fn tx(&self) -> TransportLinkUnicastTx {
        TransportLinkUnicastTx {
            inner: self.clone(),
            buffer: zcondfeat!(
                "transport_compression",
                self.config
                    .batch
                    .is_compression
                    .then_some(BBuf::with_capacity(
                        lz4_flex::block::get_maximum_output_size(self.config.batch.mtu as usize),
                    )),
                None
            ),
        }
    }

    pub(crate) fn rx(&self) -> TransportLinkUnicastRx {
        TransportLinkUnicastRx {
            link: self.link.clone(),
            config: self.config.clone(),
            #[cfg(feature = "shared-memory")]
            shm: self.shm_handoff.rx.clone(),
        }
    }

    pub(crate) async fn send(&self, msg: &TransportMessage) -> ZResult<usize> {
        let mut link = self.tx();
        link.send(msg, None).await
    }

    pub(crate) async fn recv(&self) -> ZResult<TransportMessage> {
        let mut link = self.rx();
        link.recv().await
    }

    pub(crate) async fn close(&self, reason: Option<u8>) -> ZResult<()> {
        if let Some(reason) = reason {
            // Build the close message
            let message: TransportMessage = Close {
                reason,
                session: false,
            }
            .into();
            // Send the close message on the link
            let _ = self.send(&message).await;
        }
        self.link.close().await
    }
}

impl fmt::Display for TransportLinkUnicast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.link)
    }
}

impl fmt::Debug for TransportLinkUnicast {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportLinkUnicast")
            .field("link", &self.link)
            .field("config", &self.config)
            .finish()
    }
}

impl PartialEq<Link> for TransportLinkUnicast {
    fn eq(&self, other: &Link) -> bool {
        &other.src == self.link.get_src() && &other.dst == self.link.get_dst()
    }
}

#[derive(Clone)]
pub(crate) struct TransportLinkUnicastTx {
    pub(crate) inner: TransportLinkUnicast,
    pub(crate) buffer: Option<BBuf>,
}

impl TransportLinkUnicastTx {
    pub(crate) async fn send_batch(
        &mut self,
        batch: &mut WBatch,
        priority: Option<Priority>,
    ) -> ZResult<()> {
        const ERR: &str = "Write error on link: ";

        // tracing::trace!("WBatch: {:?}", batch);

        let res = batch
            .finalize(self.buffer.as_mut())
            .map_err(|_| zerror!("{ERR}{self}"))?;

        let bytes = match res {
            Finalize::Batch => batch.as_slice(),
            Finalize::Buffer => self
                .buffer
                .as_ref()
                .ok_or_else(|| zerror!("Invalid buffer finalization"))?
                .as_slice(),
        };

        // tracing::trace!("WBytes: {:02x?}", bytes);

        // Send the message on the link
        self.inner.link.write_all(bytes, priority).await?;

        Ok(())
    }

    pub(crate) async fn send(
        &mut self,
        msg: &TransportMessage,
        priority: Option<Priority>,
    ) -> ZResult<usize> {
        const ERR: &str = "Write error on link: ";

        // Create the batch for serializing the message
        let mut batch = WBatch::new(self.inner.config.batch);
        batch.encode(msg).map_err(|_| zerror!("{ERR}{self}"))?;
        let len = batch.len() as usize;
        self.send_batch(&mut batch, priority).await?;
        Ok(len)
    }
}

impl fmt::Display for TransportLinkUnicastTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

impl fmt::Debug for TransportLinkUnicastTx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportLinkUnicastRx")
            .field("link", &self.inner.link)
            .field("config", &self.inner.config)
            .field("buffer", &self.buffer.as_ref().map(|b| b.capacity()))
            .finish()
    }
}

#[derive(Clone)]
pub(crate) struct TransportLinkUnicastRx {
    pub(crate) link: LinkUnicast,
    pub(crate) config: TransportLinkUnicastConfig,
    #[cfg(feature = "shared-memory")]
    pub(crate) shm: Arc<RxHandoffChannel>,
}

impl TransportLinkUnicastRx {
    pub async fn recv_batch<C, T>(
        &mut self,
        buff: C,
        priority: Option<Priority>,
    ) -> ZResult<RBatch<ZSlice>>
    where
        C: Fn() -> T + Copy,
        T: AsMut<[u8]> + ZSliceBuffer + 'static,
    {
        const ERR: &str = "Read error from link: ";

        let mut into = (buff)();
        let end = if self.link.is_streamed() {
            // Read and decode the message length
            let mut len = BatchSize::MIN.to_le_bytes();
            self.link.read_exact(&mut len, priority).await?;
            let l = BatchSize::from_le_bytes(len) as usize;

            // Read the bytes
            let slice = into
                .as_mut()
                .get_mut(len.len()..len.len() + l)
                .ok_or_else(|| zerror!("{ERR}{self}. Invalid batch length or buffer size."))?;
            self.link.read_exact(slice, priority).await?;
            len.len() + l
        } else {
            // Read the bytes
            self.link.read(into.as_mut(), priority).await?
        };

        // tracing::trace!("RBytes: {:02x?}", &into.as_slice()[0..end]);

        let buffer = ZSlice::new(Arc::new(into), 0, end)
            .map_err(|_| zerror!("{ERR}{self}. ZSlice index(es) out of bounds"))?;
        let mut batch = RBatch::new(self.config.batch, buffer);
        batch
            .initialize(buff)
            .map_err(|e| zerror!("{ERR}{self}. {e}."))?;

        // tracing::trace!("RBatch: {:?}", batch);

        Ok(batch)
    }

    pub async fn recv(&mut self) -> ZResult<TransportMessage> {
        let mtu = self.config.batch.mtu as usize;
        let mut batch = self
            .recv_batch(|| zenoh_buffers::vec::uninit(mtu).into_boxed_slice(), None)
            .await?;
        let msg = batch
            .decode()
            .map_err(|_| zerror!("Decode error on link: {}", self))?;
        Ok(msg)
    }
}

impl fmt::Display for TransportLinkUnicastRx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{:?}", self.link, self.config)
    }
}

impl fmt::Debug for TransportLinkUnicastRx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportLinkUnicastRx")
            .field("link", &self.link)
            .field("config", &self.config)
            .finish()
    }
}

pub(crate) struct MaybeOpenAck {
    link: TransportLinkUnicastTx,
    open_ack: Option<OpenAck>,
}

impl MaybeOpenAck {
    pub(crate) fn new(link: &TransportLinkUnicast, open_ack: Option<OpenAck>) -> Self {
        Self {
            link: link.tx(),
            open_ack,
        }
    }

    pub(crate) async fn send_open_ack(mut self) -> ZResult<()> {
        if let Some(msg) = self.open_ack {
            zcondfeat!(
                "transport_compression",
                {
                    // !!! Workaround !!! as the state of the link is set with compression once the OpenSyn is received.
                    // Here we are disabling the compression just to send the OpenAck (that is not supposed to be compressed).
                    // Then then we re-enable it, in case it was enabled, after the OpenAck has been sent.
                    let compression = self.link.inner.config.batch.is_compression;
                    self.link.inner.config.batch.is_compression = false;
                    self.link.send(&msg.into(), None).await?;
                    self.link.inner.config.batch.is_compression = compression;
                },
                {
                    self.link.send(&msg.into(), None).await?;
                }
            )
        }
        Ok(())
    }

    pub(crate) fn link(&self) -> Link {
        self.link.inner.link()
    }
}

pub(crate) struct LinkUnicastWithOpenAck {
    pub(crate) link: TransportLinkUnicast,
    ack: Option<OpenAck>,
    pub(crate) associated_link: Option<TransportLinkUnicast>,
}

impl LinkUnicastWithOpenAck {
    pub(crate) fn new(
        link: TransportLinkUnicast,
        ack: Option<OpenAck>,
        associated_link: Option<TransportLinkUnicast>,
    ) -> Self {
        Self {
            link,
            ack,
            associated_link,
        }
    }

    pub(crate) fn inner_config(&self) -> &TransportLinkUnicastConfig {
        &self.link.config
    }

    pub(crate) fn unpack(
        self,
    ) -> (
        TransportLinkUnicast,
        MaybeOpenAck,
        Option<TransportLinkUnicast>,
    ) {
        let ack = MaybeOpenAck::new(&self.link, self.ack);
        (self.link, ack, self.associated_link)
    }

    pub(crate) fn fail(self) -> (TransportLinkUnicast, Option<TransportLinkUnicast>) {
        (self.link, self.associated_link)
    }
}

impl fmt::Display for LinkUnicastWithOpenAck {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.ack.as_ref() {
            Some(ack) => write!(f, "{}({:?})", self.link, ack),
            None => write!(f, "{}", self.link),
        }
    }
}

/// Whether a transport with these links, each given as (reliable, streamed, one stream per
/// priority), sends everything on one ordered reliable stream: exactly one link, reliable and
/// streamed, without a stream per priority, and no negotiated multilink (`multilink`); without
/// it a link can still join later, so this classifies the current links only. A
/// datagram companion (QUIC mixed reliability) is a second, unreliable link.
pub(crate) fn is_one_ordered_stream(
    multilink: bool,
    links: impl IntoIterator<Item = (bool, bool, bool)>,
) -> bool {
    let mut links = links.into_iter();
    match (links.next(), links.next()) {
        (Some((reliable, streamed, priority_streams)), None) => {
            !multilink && reliable && streamed && !priority_streams
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::is_one_ordered_stream;

    // (reliable, streamed, one stream per priority)
    const TCP: (bool, bool, bool) = (true, true, false);
    const QUIC_ONE_STREAM: (bool, bool, bool) = (true, true, false);
    const QUIC_MULTISTREAM: (bool, bool, bool) = (true, true, true);
    const QUIC_DATAGRAMS: (bool, bool, bool) = (false, false, false);
    const UDP: (bool, bool, bool) = (false, false, false);

    #[test]
    fn one_reliable_streamed_link_without_priority_streams_is_ordered() {
        assert!(is_one_ordered_stream(false, [TCP]));
        assert!(is_one_ordered_stream(false, [QUIC_ONE_STREAM]));
    }

    #[test]
    fn per_priority_streams_are_not_one_ordered_stream() {
        assert!(!is_one_ordered_stream(false, [QUIC_MULTISTREAM]));
    }

    #[test]
    fn mixed_reliability_is_not_one_ordered_stream() {
        // `multistream=0` with `mixed_rel=1`: best effort goes on datagrams
        assert!(!is_one_ordered_stream(
            false,
            [QUIC_ONE_STREAM, QUIC_DATAGRAMS]
        ));
        assert!(!is_one_ordered_stream(
            false,
            [QUIC_MULTISTREAM, QUIC_DATAGRAMS]
        ));
    }

    #[test]
    fn a_transport_that_can_gain_links_is_not_one_ordered_stream() {
        assert!(!is_one_ordered_stream(true, [TCP]));
        assert!(!is_one_ordered_stream(false, [TCP, TCP]));
    }

    #[test]
    fn an_unreliable_or_missing_link_is_not_one_ordered_stream() {
        assert!(!is_one_ordered_stream(false, [UDP]));
        assert!(!is_one_ordered_stream(false, []));
    }
}
