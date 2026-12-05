// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! [`PartialSync`], a network model for partial synchrony: a base latency
//! (constant or jittered), optionally slower inbound links of some nodes, and
//! asynchrony [`Episode`]s. A message sent on an affected link during an
//! episode is held until the episode ends (GST = the episode's end), or
//! dropped. Per-message tamper rules hold or drop single messages. A
//! [`MessageCounter`] counts the messages sent.

use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
    ops::Range,
    sync::{Arc, Mutex},
    time::Duration,
};

use monad_mcp_common::{Timestamp, stub::NodeId};
use monad_sim_swarm::{Link, Network, NetworkModel, SenderModel};
use rand::Rng;
use rand_chacha::ChaChaRng;

use crate::node::{SimMessage, time_of, to_timestamp};

/// One-way latency of a link.
#[derive(Clone, Copy, Debug)]
pub enum Latency {
    Constant(Duration),
    /// uniform in `min..=max`, sampled per message
    Uniform {
        min: Duration,
        max: Duration,
    },
}

impl Latency {
    fn sample(&self, rng: &mut ChaChaRng) -> Duration {
        match *self {
            Self::Constant(latency) => latency,
            Self::Uniform { min, max } => rng.gen_range(min..=max),
        }
    }

    fn min(&self) -> Duration {
        match *self {
            Self::Constant(latency) => latency,
            Self::Uniform { min, .. } => min,
        }
    }

    fn describe(&self) -> String {
        match self {
            Self::Constant(latency) => format!("{}ms", latency.as_millis()),
            Self::Uniform { min, max } => {
                format!("U({}..{})ms", min.as_millis(), max.as_millis())
            }
        }
    }
}

/// The links an episode affects.
#[derive(Clone, Debug)]
pub enum Scope {
    All,
    /// links with an endpoint in the set (both directions)
    Nodes(BTreeSet<NodeId>),
}

impl Scope {
    fn affects(&self, from: &NodeId, to: &NodeId) -> bool {
        match self {
            Self::All => true,
            Self::Nodes(nodes) => nodes.contains(from) || nodes.contains(to),
        }
    }
}

/// What an episode does to the messages it affects.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    /// held, then delivered one latency after the episode ends (plus the
    /// network's release spread, if any)
    Delay,
    /// lost (the sim has no re-sends)
    Drop,
}

/// A period of asynchrony: messages sent during `window` on a link in
/// `scope`. The window's end is the GST of a delay episode.
#[derive(Clone, Debug)]
pub struct Episode {
    pub window: Range<Timestamp>,
    pub scope: Scope,
    pub effect: Effect,
}

/// What a tamper rule does to one message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tampering {
    /// lost
    Drop,
    /// delivered no earlier than this time (nor earlier than without it)
    HoldUntil(Timestamp),
}

/// A per-message rule of a [`PartialSync`] network: given the link's
/// endpoints, the send time and the message (a `&SimMessage<M>`, to be
/// downcast), what to do with it, if anything. Applied after the episodes,
/// never to a node's messages to itself.
pub type TamperFn =
    Arc<dyn Fn(&NodeId, &NodeId, Timestamp, &dyn Any) -> Option<Tampering> + Send + Sync>;

/// Sees each message a [`PartialSync`] network sends; see
/// [`PartialSync::watch`].
pub type WatchFn = Arc<dyn Fn(&NodeId, &NodeId, Timestamp, &dyn Any) + Send + Sync>;

/// Messages sent by one node, counted when they go on the wire (dropped ones
/// included); a node's messages to itself are not counted.
#[derive(Clone, Copy, Default, Debug)]
pub struct Sent {
    pub consensus: u64,
    pub da: u64,
    /// of all of them, those sent at or after the last episode's end (GST)
    pub after_gst: u64,
}

/// The shared message counter of a [`PartialSync`] network.
#[derive(Clone, Default)]
pub struct MessageCounter(Arc<Mutex<BTreeMap<NodeId, Sent>>>);

impl MessageCounter {
    pub fn sent(&self, node: &NodeId) -> Sent {
        let counts = self.0.lock().expect("not poisoned");
        counts.get(node).copied().unwrap_or_default()
    }

    fn record<M>(&self, from: NodeId, message: &SimMessage<M>, after_gst: bool) {
        let mut counts = self.0.lock().expect("not poisoned");
        let sent = counts.entry(from).or_default();
        match message {
            SimMessage::Cadence(_) => sent.consensus += 1,
            SimMessage::Da(_) => sent.da += 1,
        }
        sent.after_gst += u64::from(after_gst);
    }
}

/// A partially synchronous network: a base latency, optionally slower
/// inbound links of some nodes, and asynchrony [`Episode`]s.
#[derive(Clone)]
pub struct PartialSync {
    latency: Latency,
    inbound: BTreeMap<NodeId, Latency>,
    episodes: Vec<Episode>,
    // a held message is released at GST + latency + U(0, spread)
    release_spread: Option<Duration>,
    tampers: Vec<(String, TamperFn)>,
    watchers: Vec<WatchFn>,
    counter: MessageCounter,
}

impl PartialSync {
    pub fn new(latency: Latency) -> Self {
        Self {
            latency,
            inbound: BTreeMap::new(),
            episodes: Vec::new(),
            release_spread: None,
            tampers: Vec::new(),
            watchers: Vec::new(),
            counter: MessageCounter::default(),
        }
    }

    /// Messages to `node` from other nodes take `latency` instead.
    pub fn slow_inbound(mut self, node: NodeId, latency: Latency) -> Self {
        self.inbound.insert(node, latency);
        self
    }

    pub fn episode(mut self, episode: Episode) -> Self {
        self.episodes.push(episode);
        self
    }

    /// A message held by a delay episode arrives at GST + latency + U(0,
    /// `spread`), sampled per message, instead of all at GST + latency in
    /// send order.
    pub fn spread_release(mut self, spread: Duration) -> Self {
        self.release_spread = Some(spread);
        self
    }

    /// Add a per-message rule (see [`TamperFn`]); `label` goes into the
    /// description.
    pub fn tamper(
        mut self,
        label: impl Into<String>,
        rule: impl Fn(&NodeId, &NodeId, Timestamp, &dyn Any) -> Option<Tampering>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.tampers.push((label.into(), Arc::new(rule)));
        self
    }

    /// Show `watcher` every message as it is sent (sender, recipient, send
    /// time, the `&SimMessage<M>`), dropped ones included; a node's messages
    /// to itself are not shown. It changes nothing.
    pub fn watch(
        mut self,
        watcher: impl Fn(&NodeId, &NodeId, Timestamp, &dyn Any) + Send + Sync + 'static,
    ) -> Self {
        self.watchers.push(Arc::new(watcher));
        self
    }

    pub fn episodes(&self) -> &[Episode] {
        &self.episodes
    }

    pub fn counter(&self) -> MessageCounter {
        self.counter.clone()
    }

    pub fn describe(&self) -> String {
        let mut out = format!("latency={}", self.latency.describe());
        for (node, latency) in &self.inbound {
            let _ = write!(out, " inbound[{node:?}]={}", latency.describe());
        }
        if let Some(spread) = self.release_spread {
            let _ = write!(out, " release+U(0..{})ms", spread.as_millis());
        }
        for (label, _) in &self.tampers {
            let _ = write!(out, " tamper[{label}]");
        }
        out
    }

    pub fn into_network<M: Send + 'static>(self) -> Network<NodeId, SimMessage<M>> {
        Network::custom(self)
    }

    fn link_latency(&self, to: &NodeId) -> &Latency {
        self.inbound.get(to).unwrap_or(&self.latency)
    }

    // the delay of one message sent on `link`, None if it is dropped
    fn delay(
        &self,
        link: &Link<NodeId>,
        message: &dyn Any,
        rng: &mut ChaChaRng,
    ) -> Option<Duration> {
        let latency = self.link_latency(&link.to).sample(rng);
        // a node's messages to itself never cross the network
        if link.from == link.to {
            return Some(latency);
        }
        let mut arrival = link.now + latency;
        for episode in &self.episodes {
            let window = time_of(episode.window.start)..time_of(episode.window.end);
            if !window.contains(&link.now) || !episode.scope.affects(&link.from, &link.to) {
                continue;
            }
            match episode.effect {
                Effect::Drop => return None,
                Effect::Delay => {
                    let mut release = window.end + latency;
                    if let Some(spread) = self.release_spread {
                        release += rng.gen_range(Duration::ZERO..=spread);
                    }
                    arrival = arrival.max(release);
                }
            }
        }
        let sent = to_timestamp(link.now);
        for (_, rule) in &self.tampers {
            match rule(&link.from, &link.to, sent, message) {
                None => {}
                Some(Tampering::Drop) => return None,
                Some(Tampering::HoldUntil(at)) => arrival = arrival.max(time_of(at)),
            }
        }
        Some(arrival.abs_diff(link.now))
    }

    // the end of the last episode
    fn gst(&self) -> Option<Timestamp> {
        self.episodes.iter().map(|episode| episode.window.end).max()
    }
}

impl<M: Send + 'static> NetworkModel<NodeId, SimMessage<M>> for PartialSync {
    fn sender(&self, _from: &NodeId) -> Box<dyn SenderModel<NodeId, SimMessage<M>>> {
        Box::new(self.clone())
    }

    fn min_delay(&self, _from: &NodeId, to: &NodeId) -> Duration {
        self.link_latency(to).min()
    }
}

impl<M: Send + 'static> SenderModel<NodeId, SimMessage<M>> for PartialSync {
    fn deliveries(
        &mut self,
        link: &Link<NodeId>,
        message: &SimMessage<M>,
        rng: &mut ChaChaRng,
    ) -> Vec<Duration> {
        if link.from != link.to {
            let after_gst = self.gst().is_some_and(|gst| link.now >= time_of(gst));
            self.counter.record(link.from, message, after_gst);
            let sent = to_timestamp(link.now);
            for watcher in &self.watchers {
                watcher(&link.from, &link.to, sent, message as &dyn Any);
            }
        }
        self.delay(link, message as &dyn Any, rng)
            .into_iter()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::{Lane, Slot};
    use monad_sim::Time;
    use rand::SeedableRng;

    use super::*;
    use crate::{DaAnnouncement, mock_header, mock_payload};

    type Msg = SimMessage<u32>;

    const LATENCY: Duration = Duration::from_millis(20);

    fn node(i: u64) -> NodeId {
        NodeId::dummy(i)
    }

    fn ms(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn rng() -> ChaChaRng {
        ChaChaRng::seed_from_u64(7)
    }

    fn base() -> PartialSync {
        PartialSync::new(Latency::Constant(LATENCY))
    }

    fn episode(window: Range<Timestamp>, scope: Scope, effect: Effect) -> Episode {
        Episode {
            window,
            scope,
            effect,
        }
    }

    // the arrival times, in ms, of `message` sent from -> to at `sent` ms
    fn send_message(
        net: &PartialSync,
        (from, to): (u64, u64),
        sent: u64,
        message: &Msg,
        rng: &mut ChaChaRng,
    ) -> Vec<u64> {
        let mut sender = NetworkModel::<NodeId, Msg>::sender(net, &node(from));
        let link = Link {
            now: time_of(ms(sent)),
            from: node(from),
            to: node(to),
        };
        let deliveries = sender.deliveries(&link, message, rng);
        let arrival = |delay: Duration| {
            let at = to_timestamp(Time(link.now.0 + delay.as_nanos() as i128));
            (at.as_nanos() / 1_000_000) as u64
        };
        deliveries.into_iter().map(arrival).collect()
    }

    fn send(net: &PartialSync, from: u64, to: u64, sent: u64) -> Vec<u64> {
        let message = SimMessage::Cadence(0);
        send_message(net, (from, to), sent, &message, &mut rng())
    }

    fn announcement() -> Msg {
        let (proposer, slot, lane) = (node(0), Slot(0), Lane::new_unchecked(0));
        let payload = mock_payload(proposer, slot, lane);
        SimMessage::Da(DaAnnouncement {
            lane,
            header: mock_header(proposer, slot, lane, &payload),
        })
    }

    #[test]
    fn base_latency() {
        assert_eq!(send(&base(), 0, 1, 100), [120]);
        let jitter = PartialSync::new(Latency::Uniform {
            min: Duration::from_millis(5),
            max: Duration::from_millis(90),
        });
        let mut rng = rng();
        for _ in 0..100 {
            let arrivals = send_message(&jitter, (0, 1), 100, &SimMessage::Cadence(0), &mut rng);
            assert_eq!(arrivals.len(), 1);
            assert!((105..=190).contains(&arrivals[0]), "{arrivals:?}");
        }
    }

    #[test]
    fn delay_episode_holds_until_gst() {
        let net = base().episode(episode(ms(1_000)..ms(2_000), Scope::All, Effect::Delay));
        // before, at the start, just before GST, at GST and after
        assert_eq!(send(&net, 0, 1, 990), [1_010]);
        assert_eq!(send(&net, 0, 1, 1_000), [2_020]);
        assert_eq!(send(&net, 0, 1, 1_999), [2_020]);
        assert_eq!(send(&net, 0, 1, 2_000), [2_020]);
        assert_eq!(send(&net, 0, 1, 2_500), [2_520]);
        // a node's messages to itself are not affected
        assert_eq!(send(&net, 1, 1, 1_500), [1_520]);
    }

    #[test]
    fn drop_episode() {
        let net = base().episode(episode(ms(1_000)..ms(2_000), Scope::All, Effect::Drop));
        assert_eq!(send(&net, 0, 1, 999), [1_019]);
        assert!(send(&net, 0, 1, 1_000).is_empty());
        assert!(send(&net, 0, 1, 1_999).is_empty());
        assert_eq!(send(&net, 0, 1, 2_000), [2_020]);
        assert_eq!(send(&net, 1, 1, 1_500), [1_520]);
    }

    #[test]
    fn node_scope_affects_links_with_an_endpoint_in_the_set() {
        let scope = Scope::Nodes(BTreeSet::from([node(3)]));
        let net = base().episode(episode(ms(1_000)..ms(2_000), scope, Effect::Delay));
        assert_eq!(send(&net, 3, 0, 1_500), [2_020]);
        assert_eq!(send(&net, 0, 3, 1_500), [2_020]);
        assert_eq!(send(&net, 0, 1, 1_500), [1_520]);
    }

    #[test]
    fn spread_release_is_bounded_and_deterministic() {
        let net = base()
            .episode(episode(ms(1_000)..ms(2_000), Scope::All, Effect::Delay))
            .spread_release(Duration::from_millis(100));
        let arrivals = |seed| {
            let mut rng = ChaChaRng::seed_from_u64(seed);
            let message = SimMessage::Cadence(0);
            (0..50)
                .flat_map(|i| send_message(&net, (0, 1), 1_000 + i, &message, &mut rng))
                .collect::<Vec<_>>()
        };
        let first = arrivals(7);
        assert_eq!(first.len(), 50);
        assert!(first.iter().all(|at| (2_020..=2_120).contains(at)));
        // spread, not all at GST + latency
        assert!(first.iter().collect::<BTreeSet<_>>().len() > 1);
        assert_eq!(first, arrivals(7));
        assert_ne!(first, arrivals(8));
        // a message sent at or after GST is not held, so not spread
        assert_eq!(send(&net, 0, 1, 2_000), [2_020]);
    }

    #[test]
    fn slow_inbound_applies_to_messages_to_the_node() {
        let slow = Latency::Constant(Duration::from_millis(250));
        let net = base().slow_inbound(node(3), slow);
        assert_eq!(send(&net, 0, 3, 100), [350]);
        assert_eq!(send(&net, 3, 0, 100), [120]);
        assert_eq!(send(&net, 0, 1, 100), [120]);
        let min_delay =
            |from, to| NetworkModel::<NodeId, Msg>::min_delay(&net, &node(from), &node(to));
        assert_eq!(min_delay(0, 3), Duration::from_millis(250));
        assert_eq!(min_delay(3, 0), LATENCY);
    }

    #[test]
    fn tamper_holds_and_drops() {
        // hold message 1 until 500 ms, drop message 2, pass the others
        let net = base().tamper("test", |_, _, _, message| {
            match message.downcast_ref::<Msg>()? {
                SimMessage::Cadence(1) => Some(Tampering::HoldUntil(ms(500))),
                SimMessage::Cadence(2) => Some(Tampering::Drop),
                _ => None,
            }
        });
        let at = |(from, to), sent, message| {
            send_message(
                &net,
                (from, to),
                sent,
                &SimMessage::Cadence(message),
                &mut rng(),
            )
        };
        assert_eq!(at((0, 1), 100, 0), [120]);
        assert_eq!(at((0, 1), 100, 1), [500]);
        // never earlier than without the rule
        assert_eq!(at((0, 1), 490, 1), [510]);
        assert!(at((0, 1), 100, 2).is_empty());
        // never applied to a node's messages to itself
        assert_eq!(at((1, 1), 100, 2), [120]);
        assert!(net.describe().contains("tamper[test]"));
    }

    #[test]
    fn tamper_sees_the_link_and_the_send_time() {
        let net = base().tamper("from 0 to 1 before 1 s", |from, to, sent, _| {
            let matches = *from == node(0) && *to == node(1) && sent < ms(1_000);
            matches.then_some(Tampering::Drop)
        });
        assert!(send(&net, 0, 1, 999).is_empty());
        assert_eq!(send(&net, 0, 1, 1_000), [1_020]);
        assert_eq!(send(&net, 0, 2, 100), [120]);
        assert_eq!(send(&net, 2, 1, 100), [120]);
    }

    #[test]
    fn watchers_see_every_send_dropped_or_not() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = seen.clone();
        let net = base()
            .episode(episode(ms(1_000)..ms(2_000), Scope::All, Effect::Drop))
            .watch(move |from, to, sent, _| log.lock().unwrap().push((*from, *to, sent)));
        assert!(send(&net, 0, 1, 1_500).is_empty());
        assert_eq!(send(&net, 1, 0, 100), [120]);
        // not its messages to itself
        send(&net, 2, 2, 100);
        let seen = seen.lock().unwrap();
        assert_eq!(
            *seen,
            [(node(0), node(1), ms(1_500)), (node(1), node(0), ms(100))]
        );
    }

    #[test]
    fn counts_the_messages_sent() {
        let net = base().episode(episode(ms(1_000)..ms(2_000), Scope::All, Effect::Drop));
        let counter = net.counter();
        let mut rng = rng();
        let consensus = SimMessage::Cadence(0);
        // before, during (dropped, still counted), at and after GST
        send_message(&net, (0, 1), 100, &consensus, &mut rng);
        send_message(&net, (0, 1), 1_500, &consensus, &mut rng);
        send_message(&net, (0, 2), 2_000, &consensus, &mut rng);
        send_message(&net, (0, 1), 2_500, &announcement(), &mut rng);
        // to itself: not counted
        send_message(&net, (0, 0), 2_500, &consensus, &mut rng);
        send_message(&net, (1, 0), 100, &announcement(), &mut rng);

        let counts = |i| {
            let sent = counter.sent(&node(i));
            (sent.consensus, sent.da, sent.after_gst)
        };
        assert_eq!(counts(0), (3, 1, 2));
        assert_eq!(counts(1), (0, 1, 0));
        assert_eq!(counts(2), (0, 0, 0));
    }
}
