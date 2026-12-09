use std::{
    any::TypeId,
    cell::Cell,
    collections::{hash_map::Entry, HashMap},
    fmt,
    hash::Hash,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use prometheus_client::{
    collector::Collector,
    encoding::{DescriptorEncoder, EncodeLabelSet, MetricEncoder, NoLabelSet},
    metrics::{counter::Counter, family::MetricConstructor, TypedMetric},
    registry::Unit,
};

use crate::{
    keys::HistogramPerKey,
    labels::{DisconnectedLabels, LabelsSetRef, LinkLabels, TransportLabels},
    stats::StatsPath,
    StatsDirection,
};

const GARBAGE_COLLECTION_DELAY: Duration = Duration::from_secs(60);
/// The least time between two sweeps of a family when transports close.
const SWEEP_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub(crate) struct TransportFamily<S, M, C = fn() -> M>(Arc<RwLock<TransportFamilyInner<S, M, C>>>);

#[derive(Debug)]
struct TransportFamilyInner<S, M, C> {
    transports: HashMap<TransportLabels, TransportState<S, M>>,
    disconnected: HashMap<S, M>,
    constructor: C,
    /// When a close may sweep the family next: once a closed transport can be dropped, and not
    /// sooner than [`SWEEP_INTERVAL`] after the last sweep. `None` while no transport is closed.
    next_sweep: Option<Instant>,
    #[cfg(test)]
    sweeps: usize,
}

#[derive(Debug)]
struct TransportState<S, M> {
    links: HashMap<Option<LinkLabels>, HashMap<S, M>>,
    disconnection: Option<Instant>,
}

impl<S, M> Default for TransportState<S, M> {
    fn default() -> Self {
        Self {
            links: HashMap::new(),
            disconnection: None,
        }
    }
}

impl<S, M, C> Clone for TransportFamily<S, M, C> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<S: Clone + Hash + Eq, M: Default> Default for TransportFamily<S, M> {
    fn default() -> Self {
        Self::new_with_constructor(Default::default)
    }
}

impl<S: Clone + Hash + Eq, M, C: MetricConstructor<M>> TransportFamily<S, M, C> {
    pub fn new_with_constructor(constructor: C) -> Self {
        Self(Arc::new(RwLock::new(TransportFamilyInner {
            transports: Default::default(),
            disconnected: Default::default(),
            constructor,
            next_sweep: None,
            #[cfg(test)]
            sweeps: 0,
        })))
    }
}

impl<S: StatsPath<M> + Clone + Hash + Eq, M: TransportMetric + Clone, C: MetricConstructor<M>>
    TransportFamily<S, M, C>
{
    pub(crate) fn get_or_create_owned(
        &self,
        transport: &TransportLabels,
        link: Option<&LinkLabels>,
        labels: &S,
    ) -> M {
        let inner = &mut *self.0.write().unwrap();
        let family_entry = inner.transports.entry(transport.clone()).or_default();
        family_entry.disconnection = None;
        let link_entry = family_entry
            .links
            .entry(link.cloned())
            .or_default()
            .entry(labels.clone());
        let new_metric = || inner.constructor.new_metric();
        link_entry.or_insert_with(new_metric).clone()
    }

    pub(crate) fn remove_link(&self, transport: &TransportLabels, link: &LinkLabels) {
        let inner = &mut *self.0.write().unwrap();
        if let Some(family) = inner.transports.get_mut(transport) {
            if let Some(metrics) = family.links.remove(&Some(link.clone())) {
                for (labels, metric) in metrics {
                    let no_link_metrics = family.links.entry(None).or_default();
                    let new_metric = || inner.constructor.new_metric();
                    metric.drain_into(no_link_metrics.entry(labels).or_insert_with(new_metric));
                }
            }
        }
    }

    pub(crate) fn remove_transport(&self, transport: &TransportLabels) {
        self.remove_transport_at(transport, Instant::now());
    }

    /// Marks `transport` closed at `now`, and drops the transports closed for longer than
    /// [`GARBAGE_COLLECTION_DELAY`]: without that, a process whose metrics are never read would
    /// keep every closed transport, since [`Self::collect`] is the only other place that drops
    /// them. The family is swept only once a closed transport can be dropped, and at most once
    /// per [`SWEEP_INTERVAL`], so that many transports closing together do not each scan it.
    fn remove_transport_at(&self, transport: &TransportLabels, now: Instant) {
        let inner = &mut *self.0.write().unwrap();
        if let Some(family_entry) = inner.transports.get_mut(transport) {
            family_entry.disconnection = Some(now);
            let expiry = now + GARBAGE_COLLECTION_DELAY;
            inner.next_sweep = Some(inner.next_sweep.map_or(expiry, |next| next.min(expiry)));
        }
        if inner.next_sweep.is_some_and(|next| now > next) {
            inner.collect_garbage(now);
        }
    }

    fn collect(&self) -> HashMap<S, (M::Collected, Vec<TransportCollected<M>>)> {
        let inner = self.0.read().unwrap();
        let now = Instant::now();
        let mut garbage_collection: bool = false;
        let mut results = inner
            .disconnected
            .iter()
            .map(|(s, m)| (s.clone(), (m.collect(), Vec::new())))
            .collect::<HashMap<S, (M::Collected, Vec<TransportCollected<M>>)>>();
        for (transport, state) in inner.transports.iter() {
            let disconnected = state.disconnection.is_some();
            garbage_collection |= needs_garbage_collection(state.disconnection, now);
            if disconnected && !COLLECT_DISCONNECTED.get() {
                continue;
            }
            for (link, metrics) in state.links.iter() {
                for (labels, metric) in metrics {
                    let collected = metric.collect();
                    let transports = match results.entry(labels.clone()) {
                        Entry::Occupied(mut entry) => {
                            M::sum_collected(&mut entry.get_mut().0, &collected);
                            &mut entry.into_mut().1
                        }
                        Entry::Vacant(entry) => {
                            &mut entry.insert((collected.clone(), Vec::new())).1
                        }
                    };
                    let links = match transports.last_mut() {
                        Some(t) if t.transport == *transport => {
                            M::sum_collected(&mut t.collected, &collected);
                            &mut t.links
                        }
                        _ => {
                            transports.push(TransportCollected {
                                transport: transport.clone(),
                                disconnected: DisconnectedLabels { disconnected },
                                collected: collected.clone(),
                                links: Vec::new(),
                            });
                            &mut transports.last_mut().unwrap().links
                        }
                    };
                    if let Some(link) = link {
                        links.push((link.clone(), collected));
                    }
                }
            }
        }
        drop(inner);
        if garbage_collection {
            self.0.write().unwrap().collect_garbage(now);
        }
        results
    }

    pub(crate) fn merge_stats(&self, direction: StatsDirection, json: &mut serde_json::Value) {
        let inner = self.0.read().unwrap();
        for (labels, metric) in inner.disconnected.iter() {
            S::incr_stats(direction, None, None, labels, metric.collect(), json);
        }
        for (transport, family) in inner.transports.iter() {
            for (link, metrics) in family.links.iter() {
                for (labels, metric) in metrics {
                    S::incr_stats(
                        direction,
                        Some(transport),
                        link.as_ref(),
                        labels,
                        metric.collect(),
                        json,
                    );
                }
            }
        }
    }
}

fn needs_garbage_collection(disconnection: Option<Instant>, now: Instant) -> bool {
    matches!(disconnection, Some(instant) if now.duration_since(instant) > GARBAGE_COLLECTION_DELAY)
}

impl<S: Hash + Eq, M: TransportMetric, C: MetricConstructor<M>> TransportFamilyInner<S, M, C> {
    /// Drops the transports closed for longer than [`GARBAGE_COLLECTION_DELAY`]; what they
    /// counted is kept in `disconnected`.
    fn collect_garbage(&mut self, now: Instant) {
        let Self {
            transports,
            disconnected,
            constructor,
            next_sweep,
            #[cfg(test)]
            sweeps,
        } = self;
        #[cfg(test)]
        {
            *sweeps += 1;
        }
        let mut earliest_expiry: Option<Instant> = None;
        transports.retain(|_, family| {
            if needs_garbage_collection(family.disconnection, now) {
                for (labels, metric) in family
                    .links
                    .get_mut(&None)
                    .into_iter()
                    .flat_map(HashMap::drain)
                {
                    let new_metric = || constructor.new_metric();
                    metric.drain_into(disconnected.entry(labels).or_insert_with(new_metric));
                }
                return false;
            }
            if let Some(disconnection) = family.disconnection {
                let expiry = disconnection + GARBAGE_COLLECTION_DELAY;
                earliest_expiry = Some(earliest_expiry.map_or(expiry, |e| e.min(expiry)));
            }
            true
        });
        *next_sweep = earliest_expiry.map(|expiry| expiry.max(now + SWEEP_INTERVAL));
    }
}

pub(crate) trait TransportMetric: 'static {
    type Collected: Clone;
    fn drain_into(&self, other: &Self);
    fn collect(&self) -> Self::Collected;
    fn sum_collected(collected: &mut Self::Collected, other: &Self::Collected);
    fn encode(
        encoder: &mut MetricEncoder,
        labels: &impl EncodeLabelSet,
        collected: &Self::Collected,
    ) -> fmt::Result;
}

impl TransportMetric for Counter {
    type Collected = u64;

    fn drain_into(&self, other: &Self) {
        other.inc_by(self.get());
    }

    fn collect(&self) -> Self::Collected {
        self.get()
    }

    fn sum_collected(collected: &mut Self::Collected, other: &Self::Collected) {
        *collected += other;
    }

    fn encode(
        encoder: &mut MetricEncoder,
        labels: &impl EncodeLabelSet,
        collected: &Self::Collected,
    ) -> fmt::Result {
        encoder
            .encode_family(labels)?
            .encode_counter::<NoLabelSet, _, u64>(collected, None)
    }
}

struct TransportCollected<M: TransportMetric> {
    transport: TransportLabels,
    disconnected: DisconnectedLabels,
    collected: M::Collected,
    links: Vec<(LinkLabels, M::Collected)>,
}

thread_local! {
    pub(crate) static COLLECT_PER_TRANSPORT: Cell<bool> = const { Cell::new(false) };
    pub(crate) static COLLECT_PER_LINK: Cell<bool> = const { Cell::new(false) };
    pub(crate) static COLLECT_DISCONNECTED: Cell<bool> = const { Cell::new(false) };
    pub(crate) static COLLECT_PER_KEY: Cell<bool> = const { Cell::new(false) };
}

#[derive(Debug)]
pub(crate) struct TransportFamilyCollector<S, M, C> {
    pub(crate) name: String,
    pub(crate) help: String,
    pub(crate) unit: Option<Unit>,
    pub(crate) family: TransportFamily<S, M, C>,
}

impl<
        S: EncodeLabelSet + StatsPath<M> + Clone + Hash + Eq + fmt::Debug + Send + Sync + 'static,
        M: TypedMetric + TransportMetric + Clone + fmt::Debug + Send + Sync + 'static,
        C: MetricConstructor<M> + fmt::Debug + Send + Sync + 'static,
    > Collector for TransportFamilyCollector<S, M, C>
{
    fn encode(&self, mut encoder: DescriptorEncoder) -> fmt::Result {
        if TypeId::of::<M>() == TypeId::of::<HistogramPerKey>() && !COLLECT_PER_KEY.get() {
            return Ok(());
        }
        let collected = self.family.collect();
        let mut metric_encoder =
            encoder.encode_descriptor(&self.name, &self.help, self.unit.as_ref(), M::TYPE)?;
        for (labels, (collected, _)) in collected.iter() {
            M::encode(&mut metric_encoder, labels, collected)?
        }
        if COLLECT_PER_TRANSPORT.get() {
            let per_transport = format!("{name}_per_transport", name = self.name);
            let mut metric_encoder = encoder.encode_descriptor(
                &per_transport,
                &format!("{help} (per transport)", help = self.help),
                self.unit.as_ref(),
                M::TYPE,
            )?;
            for (labels, (_, transports)) in collected.iter() {
                for transport in transports {
                    let labels = (
                        LabelsSetRef(labels),
                        (LabelsSetRef(&transport.transport), transport.disconnected),
                    );
                    M::encode(&mut metric_encoder, &labels, &transport.collected)?
                }
            }
        }
        if COLLECT_PER_LINK.get()
            && collected
                .values()
                .flat_map(|(_, transports)| transports)
                .any(|t| !t.links.is_empty())
        {
            let per_link = format!("{name}_per_link", name = self.name);
            let mut metric_encoder = encoder.encode_descriptor(
                &per_link,
                &format!("{help} (per link)", help = self.help),
                self.unit.as_ref(),
                M::TYPE,
            )?;
            for (labels, (_, transports)) in collected.iter() {
                for transport in transports {
                    for (link, collected) in transport.links.iter() {
                        let labels = (
                            LabelsSetRef(labels),
                            (LabelsSetRef(&transport.transport), LabelsSetRef(link)),
                        );
                        M::encode(&mut metric_encoder, &labels, collected)?
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use prometheus_client::metrics::counter::Counter;

    use super::{TransportFamily, GARBAGE_COLLECTION_DELAY, SWEEP_INTERVAL};
    use crate::labels::{BytesLabels, TransportLabels};

    fn transport(i: usize) -> TransportLabels {
        TransportLabels {
            remote_zid: None,
            remote_whatami: None,
            remote_group: Some(format!("transport-{i}")),
            remote_cn: None,
        }
    }

    fn labels() -> BytesLabels {
        BytesLabels {
            protocol: "tcp".into(),
        }
    }

    fn open(family: &TransportFamily<BytesLabels, Counter>, i: usize, count: u64) {
        family
            .get_or_create_owned(&transport(i), None, &labels())
            .inc_by(count);
    }

    fn retained(family: &TransportFamily<BytesLabels, Counter>) -> usize {
        family.0.read().unwrap().transports.len()
    }

    fn sweeps(family: &TransportFamily<BytesLabels, Counter>) -> usize {
        family.0.read().unwrap().sweeps
    }

    fn disconnected_total(family: &TransportFamily<BytesLabels, Counter>) -> u64 {
        family
            .0
            .read()
            .unwrap()
            .disconnected
            .values()
            .map(Counter::get)
            .sum()
    }

    const PAST_DELAY: Duration = GARBAGE_COLLECTION_DELAY.saturating_add(Duration::from_secs(1));

    /// A transport closed for longer than the delay is dropped when another transport closes,
    /// although the metrics are never read; what it counted is kept.
    #[test]
    fn closed_transport_is_dropped_without_a_metrics_read() {
        let family = TransportFamily::<BytesLabels, Counter>::default();
        let start = Instant::now();
        open(&family, 0, 5);
        family.remove_transport_at(&transport(0), start);
        open(&family, 1, 7);

        family.remove_transport_at(&transport(1), start + PAST_DELAY);

        let inner = family.0.read().unwrap();
        assert!(!inner.transports.contains_key(&transport(0)));
        assert!(inner.transports.contains_key(&transport(1)));
        drop(inner);
        assert_eq!(disconnected_total(&family), 5);
    }

    /// A transport closed less than the delay ago stays readable, as before.
    #[test]
    fn recently_closed_transport_is_kept() {
        let family = TransportFamily::<BytesLabels, Counter>::default();
        let start = Instant::now();
        open(&family, 0, 5);
        family.remove_transport_at(&transport(0), start);
        open(&family, 1, 7);

        family.remove_transport_at(&transport(1), start + GARBAGE_COLLECTION_DELAY / 2);

        assert_eq!(retained(&family), 2);
        assert_eq!(disconnected_total(&family), 0);
    }

    /// Many short transports, one closing every second, the metrics never read: the family keeps
    /// only those closed within the delay (plus the sweep interval), sweeps it at most once per
    /// interval, and loses none of the counts.
    #[test]
    fn closed_transports_do_not_accumulate_without_metrics_reads() {
        const TRANSPORTS: usize = 2_000;
        let family = TransportFamily::<BytesLabels, Counter>::default();
        let start = Instant::now();
        for i in 0..TRANSPORTS {
            open(&family, i, 1);
            family.remove_transport_at(&transport(i), start + Duration::from_secs(i as u64));
        }

        let bound = (PAST_DELAY + SWEEP_INTERVAL).as_secs() as usize + 1;
        assert!(
            retained(&family) <= bound,
            "{} closed transports retained, at most {bound} expected",
            retained(&family)
        );
        let retained_count: u64 = family
            .0
            .read()
            .unwrap()
            .transports
            .values()
            .flat_map(|t| t.links.values())
            .flat_map(|m| m.values())
            .map(Counter::get)
            .sum();
        assert_eq!(
            disconnected_total(&family) + retained_count,
            TRANSPORTS as u64
        );
        let sweep_bound = TRANSPORTS / SWEEP_INTERVAL.as_secs() as usize + 1;
        assert!(
            sweeps(&family) <= sweep_bound,
            "{} sweeps for {TRANSPORTS} closes, at most {sweep_bound} expected",
            sweeps(&family)
        );
    }

    /// Many transports closing at the same instant (a router losing its network): none of these
    /// closes sweeps the family, since none of them can be dropped yet; the first close after the
    /// delay drops them all in one sweep.
    #[test]
    fn closes_at_the_same_instant_sweep_once() {
        const TRANSPORTS: usize = 2_000;
        let family = TransportFamily::<BytesLabels, Counter>::default();
        let start = Instant::now();
        for i in 0..=TRANSPORTS {
            open(&family, i, 1);
        }
        for i in 0..TRANSPORTS {
            family.remove_transport_at(&transport(i), start);
        }
        assert_eq!(sweeps(&family), 0, "closes within the delay must not sweep");
        assert_eq!(retained(&family), TRANSPORTS + 1);

        family.remove_transport_at(&transport(TRANSPORTS), start + PAST_DELAY);

        assert_eq!(sweeps(&family), 1);
        assert_eq!(
            retained(&family),
            1,
            "only the transport just closed is kept"
        );
        assert_eq!(disconnected_total(&family), TRANSPORTS as u64);
    }
}
