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
    net::SocketAddr,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use monad_pq_api::{
    NodeId, Slot, Timestamp,
    transport::{TransportInput, TransportOutput},
};
use monad_pq_net::{transport::NodeLink, wire::WireMessage};
use tokio::sync::{
    Notify,
    mpsc::{self, Receiver, Sender, error::TrySendError},
};

use crate::{
    fragment_attack::{Attacker, Poison, Victim},
    host::{Releaser, Releases, Unreleased, release_until, until},
    lock,
    mover::{Datagram, Mover},
    offset::{Offset, WallClock},
    rules::{
        Armed, Count, Decision, Engine, Fate, Held, LiveBoard, Trigger, View, framing, instant_at,
    },
    run_record::{HubCounts, InjectCounters},
    scenario::FragmentAttack,
    sim::{cadence_slot_of, wire_kind},
};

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
    pub wire: Engine<()>,
}

impl Carried {
    pub(crate) fn new(
        node: u64,
        rules: Arc<[Armed<()>]>,
        board: Arc<LiveBoard>,
        seed: u64,
        gate: Duration,
    ) -> Self {
        Self {
            mover: Mover::default(),
            attacker: Attacker::default(),
            victim: Victim::new(node),
            wire: Engine::watching(rules, board, seed, gate),
        }
    }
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
    after_quiesce: AtomicU64,
    unaddressed: AtomicU64,
    copies: AtomicU64,
    scheduled_down: AtomicBool,
    to_scheduled_down: AtomicU64,
    poisons: Mutex<VecDeque<(Instant, Poison)>>,
    poisoned: Notify,
}

pub(crate) struct Outgoing {
    from: u64,
    datagram: Datagram,
    copy: bool,
}

pub(crate) struct Hub {
    book: BTreeMap<SocketAddr, u64>,
    inbound: Vec<Inbound>,
    capacity: usize,
    start: Instant,
    end: Instant,
    clock: WallClock,
    board: Arc<LiveBoard>,
    held: Mutex<Held<Outgoing>>,
    held_changed: Notify,
    frozen: AtomicBool,
    at_end: AtomicUsize,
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
                    after_quiesce: AtomicU64::new(0),
                    unaddressed: AtomicU64::new(0),
                    copies: AtomicU64::new(0),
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
            frozen: AtomicBool::new(false),
            at_end: AtomicUsize::new(0),
        })
    }

    pub(crate) fn board(&self) -> Arc<LiveBoard> {
        Arc::clone(&self.board)
    }

    pub(crate) fn fire(&self, trigger: Trigger, event_at: Offset) {
        self.board.fire(trigger, event_at, self.clock.now());
        lock(&self.held).fired();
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

    pub(crate) fn quiesce(&self) {
        self.frozen.store(true, Ordering::Relaxed);
    }

    pub(crate) fn reached_end(&self) {
        let at_end = self.at_end.fetch_add(1, Ordering::Relaxed) + 1;
        if at_end == self.inbound.len() {
            self.quiesce();
        }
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
            after_quiesce: inbound.after_quiesce.load(Ordering::Relaxed),
            to_scheduled_down: inbound.to_scheduled_down.load(Ordering::Relaxed),
            unaddressed: inbound.unaddressed.load(Ordering::Relaxed),
            copies: inbound.copies.load(Ordering::Relaxed),
        }
    }

    fn deliver_item(
        &self,
        Outgoing {
            from,
            datagram,
            copy,
        }: Outgoing,
    ) {
        let copy = copy.then(|| datagram.clone());
        self.deliver(from, datagram, false);
        if let Some(copy) = copy {
            self.deliver(from, copy, true);
        }
    }

    fn deliver(&self, from: u64, datagram: Datagram, copy: bool) {
        let Some(&node) = self.book.get(&datagram.to) else {
            self.inbound(from)
                .unaddressed
                .fetch_add(1, Ordering::Relaxed);
            return;
        };
        let inbound = self.inbound(node);
        if self.frozen.load(Ordering::Relaxed) {
            inbound.after_quiesce.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let sent = match &*lock(&inbound.queue) {
            Some(queue) => queue.try_send(datagram),
            None => Err(TrySendError::Closed(datagram)),
        };
        let count = match sent {
            Ok(()) if copy => &inbound.copies,
            Ok(()) => return,
            Err(TrySendError::Full(_)) => &inbound.queue_full,
            Err(TrySendError::Closed(_)) if copy => return,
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
        (from, incarnation): (u64, u32),
        wire: &mut Engine<()>,
        kind: Option<(&'static str, Option<Slot>)>,
        datagrams: Vec<Datagram>,
        now: Offset,
    ) {
        let Some((kind, slot)) = kind else {
            for datagram in datagrams {
                self.deliver(from, datagram, false);
            }
            return;
        };
        for datagram in datagrams {
            let Some(&dst) = self.book.get(&datagram.to) else {
                self.deliver(from, datagram, false);
                continue;
            };
            let view = View {
                origin: from,
                incarnation,
                dst,
                kind,
                message: &(),
                now,
                bytes: &datagram.bytes,
                framing: framing(&datagram.bytes),
                slot,
            };
            let Decision { fate, copy } = wire.decision(&view);
            let item = Outgoing {
                from,
                datagram,
                copy,
            };
            match fate {
                Fate::Drop => {}
                Fate::After(Duration::ZERO) => self.deliver_item(item),
                Fate::After(by) => {
                    let due = instant_at(now + by, self.clock.now(), Instant::now());
                    lock(&self.held).due.push(due, (None, item));
                    self.held_changed.notify_one();
                }
                Fate::Until(at, then) => {
                    let fresh = self.clock.now();
                    lock(&self.held).until(at, then, item, fresh);
                    self.held_changed.notify_one();
                }
                Fate::Wait(wait) => {
                    let fresh = self.clock.now();
                    lock(&self.held).wait(&*self.board, wait, item, fresh);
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
        runtime.block_on(release_until(self, &self.held_changed, self.end))
    }

    fn settled(&self) -> MutexGuard<'_, Held<Outgoing>> {
        let mut held = lock(&self.held);
        held.settle(&*self.board, self.clock.now());
        held
    }

    pub(crate) fn released(&self, rules: usize) -> Vec<Count> {
        lock(&self.held).released(rules)
    }

    pub(crate) fn unreleased(&self) -> Unreleased {
        std::mem::take(&mut *lock(&self.held)).unreleased(self.end, |at, _| at)
    }
}

impl Releaser for Hub {
    type Item = Outgoing;

    fn next_wake(&self) -> Option<Instant> {
        self.settled().next_wake()
    }

    fn due(&self, by: Instant) -> Vec<(Instant, (Option<Offset>, Self::Item))> {
        self.settled().due.due(by)
    }

    fn release(&self, item: Self::Item) -> bool {
        self.deliver_item(item);
        true
    }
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
                    let kind = match &input {
                        TransportInput::ToWire(outbound) if !wire.is_empty() => {
                            let slot = wire.reads_slot().then(|| cadence_slot_of(&outbound.message));
                            Some((wire_kind(&outbound.message), slot.flatten()))
                        }
                        _ => None,
                    };
                    let datagrams = mover.send(self.node, input);
                    let now = self.incarnation.clock.now();
                    let origin = (self.node, self.incarnation.number);
                    self.hub.route(origin, wire, kind, datagrams, now);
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
        rules::{Action, Hold, Match, Rule, TIMER_RESOLUTION, acted},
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
                ..Carried::new(node, Arc::new([]), Arc::default(), 0, TIMER_RESOLUTION)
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
                self.hub.deliver(from, datagram, false);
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
        net.hub.deliver(0, stray, false);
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
    fn a_datagram_routed_after_the_quiesce_is_counted_apart_and_never_delivered() {
        let net = Net::later(2);
        let mut sender = net.mover(0);
        let (_handle, mut port) = net.port(1);
        net.hub.quiesce();
        net.deliver(&mut sender, 0, 1);
        let frozen = HubCounts {
            after_quiesce: 1,
            ..HubCounts::default()
        };
        assert_eq!(net.hub.counts(1), frozen);
        assert!(port.receiver.try_recv().is_err());
    }

    #[test]
    fn the_hub_freezes_only_once_every_node_reached_the_run_end() {
        let net = Net::later(4);
        let mut sender = net.mover(0);
        let (_handle, mut port) = net.port(1);
        for _ in 1..NODES {
            net.hub.reached_end();
        }
        net.deliver(&mut sender, 0, 1);
        assert!(port.receiver.try_recv().is_ok());
        net.hub.reached_end();
        net.deliver(&mut sender, 0, 1);
        assert_eq!(net.hub.counts(1).after_quiesce, 1);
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
            net.hub.route(
                (0, 0),
                &mut wire,
                Some((wire_kind(&cadence()), None)),
                datagrams,
                clock.now(),
            );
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
        let mut wire = Engine::watching(rules.into(), net.hub.board(), 0, TIMER_RESOLUTION);
        let (_one, mut one) = net.port(1);
        let (_two, mut two) = net.port(2);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        for to in [1, 2] {
            let datagrams = sender.send(0, to_wire(to, cadence()));
            net.hub.route(
                (0, 0),
                &mut wire,
                Some((wire_kind(&cadence()), None)),
                datagrams,
                clock.now(),
            );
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

    fn held_burst(jitter: Option<Action>) -> (Releases, u64) {
        let clock = first().clock;
        let net = Net::new(4, Instant::now() + Duration::from_millis(300));
        let booted = Trigger::Booted {
            node: 2,
            incarnation: 1,
        };
        let rule = |action| {
            Armed::typed(&Rule {
                name: "held".to_owned(),
                window: Slot(0)..Slot(100_000),
                matcher: Match::any().to([1]),
                action,
            })
        };
        let hold = Action::Hold(Hold {
            until: booted,
            after: Duration::from_millis(100),
            cap: clock.now() + Duration::from_secs(10),
        });
        let rules: Vec<_> = [Some(hold), jitter]
            .into_iter()
            .flatten()
            .map(rule)
            .collect();
        let mut wire = Engine::watching(rules.into(), net.hub.board(), 0, TIMER_RESOLUTION);
        let (_one, mut one) = net.port(1);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        let mut routed = 0;
        let mut route = |wire: &mut Engine<()>| {
            let datagrams = sender.send(0, to_wire(1, cadence()));
            routed += datagrams.len() as u64;
            net.hub.route(
                (0, 0),
                wire,
                Some((wire_kind(&cadence()), None)),
                datagrams,
                clock.now(),
            );
        };
        for _ in 0..3 {
            route(&mut wire);
        }
        net.hub.fire(booted, clock.now());
        for _ in 0..2 {
            route(&mut wire);
        }
        let releases = release
            .join()
            .expect("the release thread ends at the run's end");
        assert!(one.receiver.try_recv().is_ok());
        (releases, routed)
    }

    #[test]
    fn matches_after_the_fire_join_the_held_burst_s_release_group() {
        let (releases, routed) = held_burst(None);
        assert_eq!(releases.single.len(), 0);
        assert_eq!(releases.bursts.len(), 1);
        assert_eq!(releases.bursts[0].items, routed);
    }

    #[test]
    fn jitter_on_a_held_link_keeps_the_burst_one_group() {
        let jitter = Action::Jitter {
            delay: Duration::ZERO,
            max: Duration::from_millis(5),
        };
        let (releases, routed) = held_burst(Some(jitter));
        assert_eq!(releases.single.len(), 0);
        assert_eq!(releases.bursts.len(), 1);
        assert_eq!(releases.bursts[0].items, routed);
    }

    #[test]
    fn a_duplicated_datagram_reaches_the_queue_twice_at_once_or_when_due() {
        let clock = first().clock;
        let net = Net::new(4, Instant::now() + Duration::from_millis(100));
        let rule = |matcher, action| {
            Armed::typed(&Rule {
                name: "duplicate".to_owned(),
                window: Slot(0)..Slot(100_000),
                matcher,
                action,
            })
        };
        let always = Action::Duplicate {
            per_million: 1_000_000,
        };
        let delay = Action::Delay(Duration::from_millis(20));
        let rules = vec![
            rule(Match::any(), always),
            rule(Match::any().to([2]), delay),
        ];
        let mut wire = Engine::new(rules.into());
        let (_one, mut one) = net.port(1);
        let (_two, mut two) = net.port(2);
        let hub = Arc::clone(&net.hub);
        let release = thread::spawn(move || hub.release());
        let mut sender = net.mover(0);
        for to in [1, 2] {
            let datagrams = sender.send(0, to_wire(to, cadence()));
            net.hub.route(
                (0, 0),
                &mut wire,
                Some((wire_kind(&cadence()), None)),
                datagrams,
                clock.now(),
            );
        }
        release
            .join()
            .expect("the release thread ends at the run's end");
        for port in [&mut one, &mut two] {
            let first = port.receiver.try_recv().expect("the original");
            let copy = port.receiver.try_recv().expect("the copy");
            assert_eq!(first.bytes, copy.bytes);
            assert!(port.receiver.try_recv().is_err());
        }
        assert_eq!(acted(wire.counts()), [2, 1]);
        assert_eq!((net.hub.counts(1).copies, net.hub.counts(2).copies), (1, 1));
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
        net.hub.route(
            (0, 0),
            &mut wire,
            Some((wire_kind(&cadence()), None)),
            datagrams,
            clock.now(),
        );
        let releases = release
            .join()
            .expect("the release thread ends at the run's end");
        assert_eq!(releases.lag.len(), 1);
        assert_eq!(net.hub.unreleased(), Unreleased::default());
        assert!(port.receiver.try_recv().is_ok());
    }
}
