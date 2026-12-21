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
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

use monad_pq_api::{NodeId, Timestamp, transport::TransportOutput};
use monad_pq_net::{transport::NodeLink, wire::WireMessage};
use tokio::sync::mpsc::{self, Receiver, Sender, error::TrySendError};

use crate::{
    mover::{Datagram, Mover},
    run_record::{HubCounts, InjectCounters},
};

pub(crate) struct Due {
    pub at: Instant,
    pub claimed: u64,
    pub message: WireMessage,
    pub counters: InjectCounters,
}

#[derive(Default)]
pub(crate) struct Injections {
    due: VecDeque<Due>,
    forged_msg_id: u64,
}

impl Injections {
    pub(crate) fn new(due: VecDeque<Due>) -> Self {
        Self {
            due,
            forged_msg_id: 0,
        }
    }

    pub(crate) fn skip_before(&mut self, since: Instant) {
        self.due.retain(|due| due.at >= since);
    }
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
}

pub(crate) struct Hub {
    book: BTreeMap<SocketAddr, u64>,
    inbound: Vec<Inbound>,
    capacity: usize,
    start: Instant,
    end: Instant,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct PortFault {
    pub at: Option<Instant>,
    pub panics: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Hub {
    pub(crate) fn new(addresses: &[SocketAddr], capacity: usize, end: Instant) -> Arc<Self> {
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
                }
            })
            .collect();
        Arc::new(Self {
            book: (0..).zip(addresses).map(|(node, at)| (*at, node)).collect(),
            inbound,
            capacity,
            start: Instant::now(),
            end,
        })
    }

    fn inbound(&self, node: u64) -> &Inbound {
        &self.inbound[usize::try_from(node).expect("a node index")]
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        node: u64,
        mover: Mover,
        link: NodeLink,
        fault: PortFault,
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
            mover,
            link,
            receiver,
            queue,
            hub: Arc::clone(self),
            fault,
            injections,
        }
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
}

pub(crate) struct Port {
    node: u64,
    mover: Mover,
    link: NodeLink,
    receiver: Receiver<Datagram>,
    queue: Sender<Datagram>,
    hub: Arc<Hub>,
    fault: PortFault,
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

    fn inject(&mut self) {
        let (due, msg_id) = {
            let mut injections = lock(&self.injections);
            let Some(due) = injections.due.pop_front() else {
                return;
            };
            let msg_id = injections.forged_msg_id;
            injections.forged_msg_id += 1;
            (due, msg_id)
        };
        if self
            .hub
            .inbound(self.node)
            .scheduled_down
            .load(Ordering::Relaxed)
        {
            return;
        }
        let claimed = NodeId::dummy(due.claimed);
        let frames = self
            .mover
            .forge_to(self.node, claimed, msg_id, &due.message);
        due.counters.delivered.fetch_add(1, Ordering::Relaxed);
        if let Some(inbound) = self.mover.receive_all(self.hub.now(), &frames) {
            due.counters.accepted.fetch_add(1, Ordering::Relaxed);
            self.link.send(TransportOutput::FromWire(inbound));
        }
    }

    pub(crate) async fn run(mut self) -> Mover {
        loop {
            let next_due = self.next_due();
            tokio::select! {
                input = self.link.recv() => {
                    let Some(input) = input else {
                        break;
                    };
                    for datagram in self.mover.send(self.node, input) {
                        self.hub.deliver(self.node, datagram);
                    }
                }
                Some(datagram) = self.receiver.recv() => {
                    if let Some(inbound) = self.mover.receive(self.hub.now(), &datagram) {
                        self.link.send(TransportOutput::FromWire(inbound));
                    }
                }
                () = until(next_due) => self.inject(),
                () = until(self.fault.at) => {
                    assert!(!self.fault.panics, "a test fault in node {}'s hub port", self.node);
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
        self.mover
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
        EpochHandle, NodeId, Outbound, Recipients, WirePriority, da::Scheme,
        transport::TransportInput,
    };
    use monad_pq_net::{
        transport::{Link, TransportHandle},
        wire::WireMessage,
    };

    use super::*;
    use crate::{
        configgen::{ConfigGen, synthetic_address},
        mover::Origin,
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
                hub: Hub::new(&addresses, capacity, end),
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

        fn port(&self, node: u64) -> (TransportHandle, Port) {
            let (handle, link) = Link::pair();
            let port = self.hub.attach(
                node,
                self.mover(node),
                link,
                PortFault::default(),
                Arc::default(),
            );
            (handle, port)
        }

        fn deliver(&self, mover: &mut Mover, from: u64, to: u64) {
            for datagram in mover.send(from, to_wire(to, cadence())) {
                self.hub.deliver(from, datagram);
            }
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
            .map(|thread| thread.join().expect("the port ends with its link"))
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
        let injections = Injections::new([due(2, &member), due(9, &stranger)].into());
        let (mut handle, link) = Link::pair();
        let port = net.hub.attach(
            1,
            net.mover(1),
            link,
            PortFault::default(),
            Arc::new(Mutex::new(injections)),
        );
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
}
