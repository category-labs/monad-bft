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

use std::{
    collections::{BTreeMap, VecDeque},
    future::pending,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use hdrhistogram::Histogram;
use monad_pq_api::{
    NodeId, Timestamp,
    transport::{TransportInput, TransportOutput},
};
use monad_pq_net::{transport::NodeLink, wire::WireMessage};
use tokio::sync::{
    Notify,
    mpsc::{self, Receiver, Sender, error::TrySendError},
};

use crate::{
    fragment_attack::{Attacker, Poison, Victim},
    lock,
    mover::{Datagram, Mover},
    mux::hold_histogram,
    offset::{Offset, WallClock},
    rules::{Armed, Board, Count, Engine, Fate, LiveBoard, Pending, Trigger, View, Wait},
    run_record::{HubCounts, InjectCounters},
    scenario::FragmentAttack,
    sim::wire_kind,
};

const IDLE_PROBE: Duration = Duration::from_millis(10);

pub(crate) struct Due {
    pub at: Instant,
    pub claimed: u64,
    pub message: WireMessage,
    pub counters: InjectCounters,
}

pub(crate) struct Tick {
    pub at: Instant,
    pub op: usize,
    pub attack: FragmentAttack,
    pub ahead: u64,
    pub victims: Vec<u64>,
}

#[derive(Default)]
pub(crate) struct Injections {
    due: VecDeque<Due>,
    ticks: VecDeque<Tick>,
    forged_msg_id: u64,
    late: Duration,
}

impl Injections {
    pub(crate) fn new(due: VecDeque<Due>, ticks: VecDeque<Tick>) -> Self {
        Self {
            due,
            ticks,
            forged_msg_id: 0,
            late: Duration::ZERO,
        }
    }

    pub(crate) fn late(&self) -> Duration {
        self.late
    }

    pub(crate) fn skip_before(&mut self, since: Instant) {
        self.due.retain(|due| due.at >= since);
    }

    pub(crate) fn ticks_before(&mut self, until: Instant) -> Vec<Tick> {
        let missed = self.ticks.partition_point(|tick| tick.at < until);
        self.ticks.drain(..missed).collect()
    }
}

pub(crate) struct Carried {
    pub mover: Mover,
    pub attacker: Attacker,
    pub victim: Victim,
    pub wire: Engine<WireMessage>,
}

impl Carried {
    pub(crate) fn new(node: u64, rules: Arc<[Armed<WireMessage>]>, board: Arc<LiveBoard>) -> Self {
        Self {
            mover: Mover::default(),
            attacker: Attacker::default(),
            victim: Victim::new(node),
            wire: Engine::watching(rules, board),
        }
    }
}

pub(crate) struct Releases {
    pub lag: Histogram<u64>,
    pub idle: Histogram<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Unreleased {
    pub due_before_end: u64,
    pub not_due_by_end: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Incarnation {
    pub number: u32,
    pub clock: WallClock,
    pub fault: PortFault,
}

struct Inbound {
    queue: Mutex<Option<Sender<Datagram>>>,
    unattached: Mutex<Option<Receiver<Datagram>>>,
    queue_full: AtomicU64,
    to_down_before_end: AtomicU64,
    to_down_after_end: AtomicU64,
    unaddressed: AtomicU64,
    scheduled_down: AtomicBool,
    to_scheduled_down: AtomicU64,
    poisons: Mutex<VecDeque<(Instant, Poison)>>,
    poisoned: Notify,
}

struct Waiting {
    wait: Wait,
    cap: Instant,
    from: u64,
    datagram: Datagram,
}

#[derive(Default)]
struct Held {
    due: Pending<Instant, (u64, Datagram)>,
    waiting: Vec<Waiting>,
    released: BTreeMap<usize, Count>,
}

impl Held {
    fn next_wake(&self) -> Option<Instant> {
        let caps = self.waiting.iter().map(|waiting| waiting.cap);
        caps.chain(self.due.next_wake()).min()
    }
}

pub(crate) struct Hub {
    book: BTreeMap<SocketAddr, u64>,
    inbound: Vec<Inbound>,
    capacity: usize,
    start: Instant,
    end: Instant,
    clock: WallClock,
    board: Arc<LiveBoard>,
    held: Mutex<Held>,
    held_changed: Notify,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct PortFault {
    pub at: Option<Instant>,
    pub panics: bool,
}

impl Hub {
    pub(crate) fn new(
        addresses: &[SocketAddr],
        capacity: usize,
        end: Instant,
        clock: WallClock,
    ) -> Arc<Self> {
        let inbound = addresses
            .iter()
            .map(|_| {
                let (queue, receiver) = mpsc::channel(capacity);
                Inbound {
                    queue: Mutex::new(Some(queue)),
                    unattached: Mutex::new(Some(receiver)),
                    queue_full: AtomicU64::new(0),
                    to_down_before_end: AtomicU64::new(0),
                    to_down_after_end: AtomicU64::new(0),
                    unaddressed: AtomicU64::new(0),
                    scheduled_down: AtomicBool::new(false),
                    to_scheduled_down: AtomicU64::new(0),
                    poisons: Mutex::new(VecDeque::new()),
                    poisoned: Notify::new(),
                }
            })
            .collect();
        Arc::new(Self {
            book: (0..).zip(addresses).map(|(node, at)| (*at, node)).collect(),
            inbound,
            capacity,
            start: Instant::now(),
            end,
            clock,
            board: Arc::default(),
            held: Mutex::default(),
            held_changed: Notify::new(),
        })
    }

    pub(crate) fn board(&self) -> Arc<LiveBoard> {
        Arc::clone(&self.board)
    }

    pub(crate) fn fire(&self, trigger: Trigger, event_at: Offset) {
        self.board.fire(trigger, event_at, self.clock.now());
        self.held_changed.notify_one();
    }

    fn inbound(&self, node: u64) -> &Inbound {
        &self.inbound[usize::try_from(node).expect("a node index")]
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        node: u64,
        carried: Carried,
        link: NodeLink,
        incarnation: Incarnation,
        injections: Arc<Mutex<Injections>>,
    ) -> Port {
        let inbound = self.inbound(node);
        let receiver = lock(&inbound.unattached)
            .take()
            .expect("a node attaches once");
        let queue = lock(&inbound.queue)
            .clone()
            .expect("an attached node has a queue");
        Port {
            node,
            carried,
            link,
            receiver,
            queue,
            hub: Arc::clone(self),
            incarnation,
            injections,
        }
    }

    fn poison(&self, victim: u64, at: Instant, poison: Poison) {
        let inbound = self.inbound(victim);
        let mut poisons = lock(&inbound.poisons);
        let after = poisons.partition_point(|(due, _)| *due <= at);
        poisons.insert(after, (at, poison));
        drop(poisons);
        inbound.poisoned.notify_one();
    }

    fn next_poison(&self, node: u64) -> Option<Instant> {
        lock(&self.inbound(node).poisons).front().map(|(at, _)| *at)
    }

    fn take_poison(&self, node: u64) -> Option<Poison> {
        let mut poisons = lock(&self.inbound(node).poisons);
        poisons
            .front()
            .is_some_and(|(at, _)| *at <= Instant::now())
            .then(|| poisons.pop_front())
            .flatten()
            .map(|(_, poison)| poison)
    }

    pub(crate) fn skip_poisons_before(&self, node: u64, since: Instant) {
        lock(&self.inbound(node).poisons).retain(|(at, _)| *at >= since);
    }

    pub(crate) fn timestamp_at(&self, at: Instant) -> Timestamp {
        Timestamp::from_nanos(at.saturating_duration_since(self.start).as_nanos())
    }

    pub(crate) fn close(&self, node: u64) {
        let inbound = self.inbound(node);
        inbound.scheduled_down.store(false, Ordering::Relaxed);
        if lock(&inbound.unattached).take().is_some() {
            *lock(&inbound.queue) = None;
        }
    }

    pub(crate) fn down(&self, node: u64) {
        let inbound = self.inbound(node);
        inbound.scheduled_down.store(true, Ordering::Relaxed);
        *lock(&inbound.queue) = None;
        *lock(&inbound.unattached) = None;
    }

    pub(crate) fn up(&self, node: u64) {
        let inbound = self.inbound(node);
        let (queue, receiver) = mpsc::channel(self.capacity);
        *lock(&inbound.unattached) = Some(receiver);
        *lock(&inbound.queue) = Some(queue);
        inbound.scheduled_down.store(false, Ordering::Relaxed);
    }

    pub(crate) fn counts(&self, node: u64) -> HubCounts {
        let inbound = self.inbound(node);
        HubCounts {
            queue_full: inbound.queue_full.load(Ordering::Relaxed),
            to_down_before_end: inbound.to_down_before_end.load(Ordering::Relaxed),
            to_down_after_end: inbound.to_down_after_end.load(Ordering::Relaxed),
            to_scheduled_down: inbound.to_scheduled_down.load(Ordering::Relaxed),
            unaddressed: inbound.unaddressed.load(Ordering::Relaxed),
        }
    }

    fn deliver(&self, from: u64, datagram: Datagram) {
        let Some(&node) = self.book.get(&datagram.to) else {
            self.inbound(from)
                .unaddressed
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let inbound = self.inbound(node);
        let sent = match &*lock(&inbound.queue) {
            Some(queue) => queue.try_send(datagram),
            None => Err(TrySendError::Closed(datagram)),
        };
        let count = match sent {
            Ok(()) => return,
            Err(TrySendError::Full(_)) => &inbound.queue_full,
            Err(TrySendError::Closed(_)) if inbound.scheduled_down.load(Ordering::Relaxed) => {
                &inbound.to_scheduled_down
            }
            Err(TrySendError::Closed(_)) if Instant::now() < self.end => {
                &inbound.to_down_before_end
            }
            Err(TrySendError::Closed(_)) => &inbound.to_down_after_end,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    fn now(&self) -> Timestamp {
        Timestamp::from_nanos(self.start.elapsed().as_nanos())
    }

    fn route(
        &self,
        from: u64,
        wire: &mut Engine<WireMessage>,
        message: Option<&WireMessage>,
        datagrams: Vec<Datagram>,
        now: Offset,
    ) {
        let Some(message) = message else {
            for datagram in datagrams {
                self.deliver(from, datagram);
            }
            return;
        };
        let kind = wire_kind(message);
        for datagram in datagrams {
            let Some(&dst) = self.book.get(&datagram.to) else {
                self.deliver(from, datagram);
                continue;
            };
            let view = View {
                origin: from,
                dst,
                kind,
                message,
                now,
            };
            match wire.decide(&view) {
                Fate::Drop => {}
                Fate::After(Duration::ZERO) => self.deliver(from, datagram),
                Fate::After(by) => {
                    lock(&self.held)
                        .due
                        .push(Instant::now() + by, (from, datagram));
                    self.held_changed.notify_one();
                }
                Fate::Wait(wait) => {
                    let cap = self
                        .clock
                        .instant_of(wait.hold.cap)
                        .unwrap_or_else(Instant::now);
                    lock(&self.held).waiting.push(Waiting {
                        wait,
                        cap,
                        from,
                        datagram,
                    });
                    self.held_changed.notify_one();
                }
            }
        }
    }

    pub(crate) fn release(&self) -> Releases {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("the hub's release runtime");
        let mut releases = Releases {
            lag: hold_histogram(),
            idle: hold_histogram(),
        };
        runtime.block_on(self.release_until(&mut releases));
        releases
    }

    async fn release_until(&self, releases: &mut Releases) {
        let mut probe = Instant::now() + IDLE_PROBE;
        loop {
            let woken = self.held_changed.notified();
            let next = {
                let mut held = lock(&self.held);
                self.settle(&mut held);
                held.next_wake()
            };
            let ended = tokio::select! {
                () = until(next) => false,
                () = woken => false,
                () = tokio::time::sleep_until(probe.into()) => {
                    releases.idle.saturating_record(nanos(probe.elapsed()));
                    probe = Instant::now() + IDLE_PROBE;
                    false
                }
                () = tokio::time::sleep_until(self.end.into()) => true,
            };
            let now = Instant::now();
            let due = {
                let mut held = lock(&self.held);
                self.settle(&mut held);
                held.due.due(if ended { self.end } else { now })
            };
            for (at, (from, datagram)) in due {
                releases.lag.saturating_record(nanos(now - at));
                self.deliver(from, datagram);
            }
            if ended {
                break;
            }
        }
    }

    fn settle(&self, held: &mut Held) {
        let now = self.clock.now();
        for waiting in std::mem::take(&mut held.waiting) {
            let known = self.board.known(waiting.wait.hold.until);
            let Some((at, release)) = waiting.wait.settle(known, now) else {
                held.waiting.push(waiting);
                continue;
            };
            held.released
                .entry(waiting.wait.rule)
                .or_default()
                .released(release);
            let at = self.clock.instant_of(at).unwrap_or_else(Instant::now) + waiting.wait.then;
            held.due.push(at, (waiting.from, waiting.datagram));
        }
    }

    pub(crate) fn released(&self, rules: usize) -> Vec<Count> {
        let held = lock(&self.held);
        (0..rules)
            .map(|rule| held.released.get(&rule).copied().unwrap_or_default())
            .collect()
    }

    pub(crate) fn unreleased(&self) -> Unreleased {
        let Held { due, waiting, .. } = std::mem::take(&mut *lock(&self.held));
        let mut unreleased = Unreleased::default();
        let caps = waiting.into_iter().map(|waiting| waiting.cap);
        for at in caps.chain(due.unreleased().map(|(at, _)| at)) {
            match at < self.end {
                true => unreleased.due_before_end += 1,
                false => unreleased.not_due_by_end += 1,
            }
        }
        unreleased
    }
}

fn nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) struct Port {
    node: u64,
    carried: Carried,
    link: NodeLink,
    receiver: Receiver<Datagram>,
    queue: Sender<Datagram>,
    hub: Arc<Hub>,
    incarnation: Incarnation,
    injections: Arc<Mutex<Injections>>,
}

async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at.into()).await,
        None => pending().await,
    }
}

impl Port {
    fn next_due(&self) -> Option<Instant> {
        lock(&self.injections).due.front().map(|due| due.at)
    }

    fn next_tick(&self) -> Option<Instant> {
        lock(&self.injections).ticks.front().map(|tick| tick.at)
    }

    fn scheduled_down(&self) -> bool {
        self.hub
            .inbound(self.node)
            .scheduled_down
            .load(Ordering::Relaxed)
    }

    fn tick(&mut self) {
        let Some(tick) = lock(&self.injections).ticks.pop_front() else {
            return;
        };
        let down = self.scheduled_down();
        let mover = (!down).then_some(&self.carried.mover);
        let (node, incarnation) = (self.node, self.incarnation.number);
        let attacker = &mut self.carried.attacker;
        let Some(seen) = attacker.tick(tick.op, tick.ahead, mover, node, incarnation, down) else {
            return;
        };
        let poison = Poison {
            op: tick.op,
            attack: tick.attack,
            claimed: NodeId::dummy(node),
            seen,
            ahead: tick.ahead,
        };
        let at = Instant::now();
        for victim in tick.victims {
            self.hub.poison(victim, at, poison);
        }
    }

    fn poisoned(&mut self) {
        let Some(poison) = self.hub.take_poison(self.node) else {
            return;
        };
        if self.scheduled_down() {
            return;
        }
        let Carried { mover, victim, .. } = &mut self.carried;
        let now = self.hub.now();
        for inbound in victim.poison(mover, self.incarnation.number, now, poison) {
            self.link.send(TransportOutput::FromWire(inbound));
        }
    }

    fn inject(&mut self) {
        let (due, msg_id) = {
            let mut injections = lock(&self.injections);
            let Some(due) = injections.due.pop_front() else {
                return;
            };
            injections.late = injections.late.max(due.at.elapsed());
            let msg_id = injections.forged_msg_id;
            injections.forged_msg_id += 1;
            (due, msg_id)
        };
        if self.scheduled_down() {
            return;
        }
        let claimed = NodeId::dummy(due.claimed);
        let mover = &mut self.carried.mover;
        let frames = mover.forge_to(self.node, claimed, msg_id, &due.message);
        due.counters.delivered.fetch_add(1, Ordering::Relaxed);
        if let Some(inbound) = mover.receive_all(self.hub.now(), &frames) {
            due.counters.accepted.fetch_add(1, Ordering::Relaxed);
            self.link.send(TransportOutput::FromWire(inbound));
        }
    }

    pub(crate) async fn run(mut self) -> Carried {
        let hub = Arc::clone(&self.hub);
        let notify = &hub.inbound(self.node).poisoned;
        loop {
            let woken = notify.notified();
            let (next_due, next_tick) = (self.next_due(), self.next_tick());
            let next_poison = hub.next_poison(self.node);
            let fault = self.incarnation.fault;
            tokio::select! {
                input = self.link.recv() => {
                    let Some(input) = input else {
                        break;
                    };
                    let Carried { mover, attacker, wire, .. } = &mut self.carried;
                    let message = match &input {
                        TransportInput::ToWire(outbound) if !wire.is_empty() => {
                            Some(outbound.message.clone())
                        }
                        _ => None,
                    };
                    let datagrams = mover.send(self.node, input);
                    let now = self.incarnation.clock.now();
                    self.hub.route(self.node, wire, message.as_ref(), datagrams, now);
                    attacker.note_spent(mover, self.node, self.incarnation.number, now);
                }
                Some(datagram) = self.receiver.recv() => {
                    let mover = &mut self.carried.mover;
                    if let Some(inbound) = mover.receive(self.hub.now(), &datagram) {
                        self.link.send(TransportOutput::FromWire(inbound));
                    }
                }
                () = until(next_due) => self.inject(),
                () = until(next_tick) => self.tick(),
                () = until(next_poison) => self.poisoned(),
                () = woken => {}
                () = until(fault.at) => {
                    assert!(!fault.panics, "a test fault in node {}'s hub port", self.node);
                    break;
                }
            }
        }
        let mut queue = lock(&self.hub.inbound(self.node).queue);
        if queue
            .as_ref()
            .is_some_and(|held| held.same_channel(&self.queue))
        {
            *queue = None;
        }
        drop(queue);
        self.carried
    }
}

#[cfg(test)]
mod tests {
    use std::{
        thread,
        time::{Duration, Instant},
    };

    use bytes::Bytes;
    use monad_pq_api::{
        EpochHandle, NodeId, Outbound, Recipients, Slot, WirePriority, da::Scheme,
        transport::TransportInput,
    };
    use monad_pq_net::{
        transport::{Link, TransportHandle},
        wire::WireMessage,
    };
    use monad_pq_node::harness::Clock;

    use super::*;
    use crate::{
        configgen::{ConfigGen, synthetic_address},
        mover::Origin,
        rules::{Action, Hold, Match, Rule, acted},
    };

    const NODES: u64 = 4;

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    }

    struct Net {
        generator: ConfigGen,
        epoch: EpochHandle,
        hub: Arc<Hub>,
    }

    impl Net {
        fn new(capacity: usize, end: Instant) -> Self {
            let generator = ConfigGen::sim(NODES, 7)
                .scheme(Scheme::D33LeanSig)
                .synthetic_addresses();
            let node = generator.node(0).node;
            let epoch = node.epoch_manager().expect("valid").genesis();
            let addresses: Vec<SocketAddr> = (0..NODES).map(synthetic_address).collect();
            Self {
                generator,
                epoch,
                hub: Hub::new(&addresses, capacity, end, first().clock),
            }
        }

        fn later(capacity: usize) -> Self {
            Self::new(capacity, Instant::now() + Duration::from_secs(60))
        }

        fn mover(&self, node: u64) -> Mover {
            let mut mover = Mover::default();
            mover.boot(&self.generator.node(node), 0, self.epoch.clone());
            mover
        }

        fn carried(&self, node: u64) -> Carried {
            Carried {
                mover: self.mover(node),
                ..Carried::new(node, Arc::new([]), Arc::default())
            }
        }

        fn port(&self, node: u64) -> (TransportHandle, Port) {
            let (handle, link) = Link::pair();
            let port = self
                .hub
                .attach(node, self.carried(node), link, first(), Arc::default());
            (handle, port)
        }

        fn deliver(&self, mover: &mut Mover, from: u64, to: u64) {
            for datagram in mover.send(from, to_wire(to, cadence())) {
                self.hub.deliver(from, datagram);
            }
        }
    }

    fn first() -> Incarnation {
        Incarnation {
            number: 0,
            clock: WallClock::genesis_after(Clock::start(), Duration::ZERO),
            fault: PortFault::default(),
        }
    }

    fn cadence() -> WireMessage {
        WireMessage::Cadence(Bytes::from_static(b"c"))
    }

    fn to_wire(to: u64, message: WireMessage) -> TransportInput<WireMessage> {
        TransportInput::ToWire(Outbound {
            to: Recipients::Node(NodeId::dummy(to)),
            message,
            qos: WirePriority::Regular,
        })
    }

    fn received(handle: &mut TransportHandle) -> (NodeId, WireMessage) {
        let output = runtime()
            .block_on(async { tokio::time::timeout(Duration::from_secs(5), handle.recv()).await });
        match output.expect("in time").expect("the port is up") {
            TransportOutput::FromWire(inbound) => (inbound.sender, inbound.message),
            TransportOutput::LinkLatency(_) => panic!("no latency from the hub"),
        }
    }

    #[test]
    fn two_node_threads_exchange_messages_over_the_hub() {
        let net = Net::later(64);
        let (mut handles, threads): (Vec<TransportHandle>, Vec<_>) = (0..2)
            .map(|node| {
                let (handle, port) = net.port(node);
                let thread = thread::Builder::new()
                    .name(format!("node-{node}"))
                    .spawn(move || runtime().block_on(port.run()))
                    .expect("a node thread");
                (handle, thread)
            })
            .unzip();
        let fragmented = WireMessage::ChainSync(Bytes::from(vec![3; 3000]));
        assert!(handles[0].send(to_wire(1, fragmented.clone())));
        assert_eq!(received(&mut handles[1]), (NodeId::dummy(0), fragmented));
        assert!(handles[1].send(to_wire(0, cadence())));
        assert_eq!(received(&mut handles[0]), (NodeId::dummy(1), cadence()));

        drop(handles);
        let mut movers: Vec<Mover> = threads
            .into_iter()
            .map(|thread| thread.join().expect("the port ends with its link").mover)
            .collect();
        let (zero, one) = (movers[0].counters(0, 0), movers[1].counters(1, 0));
        assert!(zero.frames_sent > 1);
        assert_eq!(zero.frames_received, 1);
        assert_eq!(one.frames_received, zero.frames_sent);
        assert_eq!(one.fragmented_reassembled, 1);
        for node in 0..2 {
            assert_eq!(net.hub.counts(node), HubCounts::default());
        }
        net.deliver(&mut movers[0], 0, 1);
        assert_eq!(net.hub.counts(1).to_down_before_end, 1);
    }

    #[test]
    fn datagrams_to_a_node_not_yet_attached_wait_in_its_queue() {
        let net = Net::later(4);
        let mut sender = net.mover(0);
        net.deliver(&mut sender, 0, 1);
        assert_eq!(net.hub.counts(1), HubCounts::default());
        let (_handle, mut port) = net.port(1);
        assert!(port.receiver.try_recv().is_ok());
    }

    #[test]
    fn a_full_queue_and_a_down_node_count_their_drops() {
        let net = Net::later(1);
        let mut sender = net.mover(0);
        let (_receiver, receiver_port) = net.port(1);
        for _ in 0..3 {
            net.deliver(&mut sender, 0, 1);
        }
        let full = HubCounts {
            queue_full: 2,
            ..HubCounts::default()
        };
        assert_eq!(net.hub.counts(1), full);

        drop(receiver_port);
        net.hub.close(3);
        net.deliver(&mut sender, 0, 1);
        net.deliver(&mut sender, 0, 3);
        assert_eq!(net.hub.counts(1).to_down_before_end, 1);
        assert_eq!(net.hub.counts(3).to_down_before_end, 1);

        let stray = Datagram {
            from: synthetic_address(0),
            to: SocketAddr::from(([10, 9, 9, 9], 1)),
            bytes: Bytes::new(),
            origin: Origin::Forged,
        };
        net.hub.deliver(0, stray);
        assert_eq!(net.hub.counts(0).unaddressed, 1);
    }

    #[test]
    fn a_datagram_to_a_down_node_after_the_end_is_counted_apart() {
        let net = Net::new(4, Instant::now());
        let mut sender = net.mover(0);
        net.hub.close(2);
        net.deliver(&mut sender, 0, 2);
        let after = HubCounts {
            to_down_after_end: 1,
            ..HubCounts::default()
        };
        assert_eq!(net.hub.counts(2), after);
    }

    #[test]
    fn a_node_down_by_the_schedule_counts_apart_and_re_attaches_on_a_fresh_queue() {
        let net = Net::later(4);
        let mut sender = net.mover(0);
        let (handle, port) = net.port(1);
        net.hub.down(1);
        net.deliver(&mut sender, 0, 1);
        let down = HubCounts {
            to_scheduled_down: 1,
            ..HubCounts::default()
        };
        assert_eq!(net.hub.counts(1), down);
        net.hub.up(1);
        drop(handle);
        runtime().block_on(port.run());
        net.deliver(&mut sender, 0, 1);
        assert_eq!(net.hub.counts(1), down);
        let (_handle, mut port) = net.port(1);
        assert!(port.receiver.try_recv().is_ok());
    }

    #[test]
    fn injections_are_forged_through_the_target_s_mover_and_counted() {
        let net = Net::later(4);
        let at = Instant::now();
        let (member, stranger) = (InjectCounters::default(), InjectCounters::default());
        let due = |claimed, counters: &InjectCounters| Due {
            at,
            claimed,
            message: cadence(),
            counters: counters.clone(),
        };
        let injections =
            Injections::new([due(2, &member), due(9, &stranger)].into(), VecDeque::new());
        let (mut handle, link) = Link::pair();
        let injections = Arc::new(Mutex::new(injections));
        let port = net.hub.attach(1, net.carried(1), link, first(), injections);
        let thread = thread::spawn(move || runtime().block_on(port.run()));
        assert_eq!(received(&mut handle), (NodeId::dummy(2), cadence()));
        drop(handle);
        thread.join().expect("the port ends with its link");
        let count = |counters: &InjectCounters| {
            (
                counters.delivered.load(Ordering::Relaxed),
                counters.accepted.load(Ordering::Relaxed),
            )
        };
        assert_eq!((count(&member), count(&stranger)), ((1, 1), (1, 0)));
    }

    #[test]
    fn held_datagrams_are_released_when_due_and_counted_against_their_recipient() {
        let clock = first().clock;
        let net = Net::new(4, Instant::now() + Duration::from_millis(400));
        let held = |to, millis| {
            Armed::typed(&Rule {
                name: "held".to_owned(),
                window: Slot(0)..Slot(100_000),
                matcher: Match::any().to([to]),
                action: Action::Delay(Duration::from_millis(millis)),
            })
        };
        let mut wire = Engine::new(vec![held(1, 50), held(2, 50), held(3, 5_000)].into());
        let (_handle, mut port) = net.port(1);
        net.hub.down(2);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        for to in 1..4 {
            let datagrams = sender.send(0, to_wire(to, cadence()));
            net.hub
                .route(0, &mut wire, Some(&cadence()), datagrams, clock.now());
        }
        assert!(port.receiver.try_recv().is_err());
        let releases = release
            .join()
            .expect("the release thread ends at the run's end");
        assert!(port.receiver.try_recv().is_ok());
        assert_eq!(acted(wire.counts()), [1, 1, 1]);
        assert_eq!(releases.lag.len(), 2);
        assert!(!releases.idle.is_empty());
        let unreleased = Unreleased {
            due_before_end: 0,
            not_due_by_end: 1,
        };
        assert_eq!(net.hub.unreleased(), unreleased);
        assert_eq!(net.hub.counts(2).to_scheduled_down, 1);
        assert_eq!(net.hub.counts(3), HubCounts::default());
    }

    #[test]
    fn held_datagrams_wait_for_their_trigger_or_else_their_cap() {
        let clock = first().clock;
        let net = Net::new(4, Instant::now() + Duration::from_millis(400));
        let booted = |node| Trigger::Booted {
            node,
            incarnation: 1,
        };
        let cap = clock.now() + Duration::from_millis(200);
        let hold = |to, node| {
            Armed::typed(&Rule {
                name: "held".to_owned(),
                window: Slot(0)..Slot(100_000),
                matcher: Match::any().to([to]),
                action: Action::Hold(Hold {
                    until: booted(node),
                    after: Duration::from_millis(20),
                    cap,
                }),
            })
        };
        let rules = vec![hold(1, 2), hold(2, 3)];
        let mut wire = Engine::watching(rules.into(), net.hub.board());
        let (_one, mut one) = net.port(1);
        let (_two, mut two) = net.port(2);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        for to in [1, 2] {
            let datagrams = sender.send(0, to_wire(to, cadence()));
            net.hub
                .route(0, &mut wire, Some(&cadence()), datagrams, clock.now());
        }
        thread::sleep(Duration::from_millis(50));
        assert!(one.receiver.try_recv().is_err());
        net.hub.fire(booted(2), clock.now());
        let releases = release
            .join()
            .expect("the release thread ends at the run's end");
        assert!(one.receiver.try_recv().is_ok());
        assert!(two.receiver.try_recv().is_ok());
        assert_eq!(acted(wire.counts()), [1, 1]);
        let (by_trigger, by_cap) = (
            Count {
                by_trigger: 1,
                ..Count::default()
            },
            Count {
                by_cap: 1,
                ..Count::default()
            },
        );
        assert_eq!(net.hub.released(2), [by_trigger, by_cap]);
        assert_eq!(releases.lag.len(), 2);
        assert_eq!(net.hub.unreleased(), Unreleased::default());
    }

    #[test]
    fn a_datagram_due_in_the_last_tick_is_released_not_tallied() {
        let clock = first().clock;
        let end = Instant::now() + Duration::from_millis(100);
        let net = Net::new(4, end);
        let (_handle, mut port) = net.port(1);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        let datagrams = sender.send(0, to_wire(1, cadence()));
        let by = end - Instant::now() - Duration::from_micros(100);
        let mut wire = Engine::new(
            vec![Armed::typed(&Rule {
                name: "last tick".to_owned(),
                window: Slot(0)..Slot(100_000),
                matcher: Match::any(),
                action: Action::Delay(by),
            })]
            .into(),
        );
        net.hub
            .route(0, &mut wire, Some(&cadence()), datagrams, clock.now());
        let releases = release
            .join()
            .expect("the release thread ends at the run's end");
        assert_eq!(releases.lag.len(), 1);
        assert_eq!(net.hub.unreleased(), Unreleased::default());
        assert!(port.receiver.try_recv().is_ok());
    }
}
