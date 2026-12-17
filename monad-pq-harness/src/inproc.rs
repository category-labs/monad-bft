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

//! Every node in the harness process: one bounded in-memory queue per
//! receiving node, fed by the senders' transport tasks with the frames'
//! shared bytes, never copied. A full queue drops and counts, like a full
//! socket buffer. Nodes run on one shared runtime, or each on a
//! current-thread runtime of its own thread; stopping a node drops its
//! future.

use std::{
    future::Future,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread,
};

use monad_mcp_node::{
    EpochHandle,
    network::{AppMessage, WireAppMessage, WireInbound, node_ids},
};
use monad_pq_node::{
    common::NodeId,
    harness::{NodeLink, StartTransport},
    transport::{HEADER_LEN, MAX_FRAME_LEN},
};
use serde_json::{Value, json};
use tokio::{
    runtime::{Builder, Runtime},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

type Inbound = WireInbound<WireAppMessage>;

#[repr(align(64))]
#[derive(Default)]
struct Counter(AtomicU64);

pub struct Hub {
    queues: Vec<mpsc::Sender<Inbound>>,
    receivers: Vec<Mutex<Option<mpsc::Receiver<Inbound>>>>,
    frozen: AtomicBool,
    sent: Vec<Counter>,
    full: Vec<Counter>,
}

impl Hub {
    pub fn new(n: usize, capacity: usize) -> Arc<Self> {
        let (queues, receivers) = (0..n)
            .map(|_| {
                let (tx, rx) = mpsc::channel(capacity);
                (tx, Mutex::new(Some(rx)))
            })
            .unzip();
        Arc::new(Self {
            queues,
            receivers,
            frozen: AtomicBool::new(false),
            sent: (0..n).map(|_| Counter::default()).collect(),
            full: (0..n).map(|_| Counter::default()).collect(),
        })
    }

    pub fn freeze(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    pub fn stats(&self) -> Value {
        let full: Vec<u64> = self
            .full
            .iter()
            .map(|c| c.0.load(Ordering::Relaxed))
            .collect();
        json!({
            "frames": self.sent.iter().map(|c| c.0.load(Ordering::Relaxed)).sum::<u64>(),
            "queue_full": full.iter().sum::<u64>(),
            "max_queue_full_at_a_node": full.iter().max(),
            "nodes_with_queue_full": full.iter().filter(|f| **f > 0).count(),
        })
    }

    fn deliver(&self, from: usize, to: usize, inbound: Inbound) {
        match self.queues[to].try_send(inbound) {
            Ok(()) => {
                self.sent[from].0.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.full[to].0.fetch_add(1, Ordering::Relaxed);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
}

// a node's inbound queue, given back to the hub when its transport stops
struct Lease {
    hub: Arc<Hub>,
    me: usize,
    rx: Option<mpsc::Receiver<Inbound>>,
}

impl Drop for Lease {
    fn drop(&mut self) {
        *self.hub.receivers[self.me].lock().expect("hub lock") = self.rx.take();
    }
}

fn frame_len(message: &WireAppMessage) -> usize {
    let (AppMessage::Cadence(payload)
    | AppMessage::Chunk(payload)
    | AppMessage::ChunkRequest(payload)
    | AppMessage::Tx(payload)) = message;
    HEADER_LEN + payload.len()
}

// the node's transport over the hub; on_start runs once it receives
pub fn transport(
    hub: Arc<Hub>,
    me: usize,
    on_start: impl FnOnce() + Send + 'static,
) -> StartTransport {
    Box::new(move |link: NodeLink, epoch_handle: EpochHandle| {
        Box::pin(run(hub, me, link, epoch_handle, on_start))
    })
}

async fn run(
    hub: Arc<Hub>,
    me: usize,
    mut link: NodeLink,
    epoch_handle: EpochHandle,
    on_start: impl FnOnce(),
) {
    let rx = hub.receivers[me].lock().expect("hub lock").take();
    let mut lease = Lease {
        hub: hub.clone(),
        me,
        rx,
    };
    let Some(rx) = lease.rx.as_mut() else {
        tracing::error!("inbound queue already taken");
        return;
    };
    while rx.try_recv().is_ok() {}
    on_start();
    let id = NodeId::dummy(me as u64);
    loop {
        tokio::select! {
            inbound = rx.recv() => match inbound {
                Some(inbound) => link.send(inbound),
                None => return,
            },
            outbound = link.recv() => {
                let Some(outbound) = outbound else {
                    return;
                };
                if hub.frozen.load(Ordering::Relaxed) {
                    continue;
                }
                let len = frame_len(&outbound.message);
                if len > MAX_FRAME_LEN {
                    tracing::warn!(len, "frame exceeds the mtu, dropped");
                    continue;
                }
                for to in node_ids(&outbound.to, &epoch_handle) {
                    let to = u64::from(to) as usize;
                    let inbound = WireInbound { sender: id, message: outbound.message.clone() };
                    if to == me {
                        link.send(inbound);
                    } else if to < hub.queues.len() {
                        hub.deliver(me, to, inbound);
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
pub enum Mode {
    Shared { workers: usize },
    PerNode,
}

impl Mode {
    pub fn label(&self) -> String {
        match self {
            Self::Shared { workers } => format!("shared-{workers}"),
            Self::PerNode => "per-node".into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ended {
    Exited,
    Panicked,
}

impl Ended {
    pub fn label(self) -> &'static str {
        match self {
            Self::Exited => "exited",
            Self::Panicked => "panicked",
        }
    }
}

enum Hosted {
    Task(JoinHandle<()>),
    Thread {
        stop: oneshot::Sender<()>,
        thread: thread::JoinHandle<bool>,
    },
}

pub struct Host {
    runtime: Option<Runtime>,
    nodes: Vec<Option<Hosted>>,
}

impl Host {
    pub fn new(n: usize, mode: Mode) -> io::Result<Self> {
        let runtime = match mode {
            Mode::Shared { workers } => Some(
                Builder::new_multi_thread()
                    .worker_threads(workers)
                    .enable_all()
                    .build()?,
            ),
            Mode::PerNode => None,
        };
        Ok(Self {
            runtime,
            nodes: (0..n).map(|_| None).collect(),
        })
    }

    pub fn running(&self, i: usize) -> bool {
        self.nodes[i].is_some()
    }

    pub fn start(
        &mut self,
        i: usize,
        node: impl Future<Output = ()> + Send + 'static,
    ) -> io::Result<()> {
        if self.nodes[i].is_some() {
            return Err(io::Error::other(format!("node {i} is still running")));
        }
        let hosted = match &self.runtime {
            Some(runtime) => Hosted::Task(runtime.spawn(node)),
            None => {
                let runtime = Builder::new_current_thread().enable_all().build()?;
                let (stop, stopped) = oneshot::channel::<()>();
                let thread = thread::Builder::new()
                    .name(format!("node-{i}"))
                    .spawn(move || {
                        runtime.block_on(async {
                            tokio::select! {
                                () = node => true,
                                _ = stopped => false,
                            }
                        })
                    })?;
                Hosted::Thread { stop, thread }
            }
        };
        self.nodes[i] = Some(hosted);
        Ok(())
    }

    // drops the node's future and the tasks it spawned, and waits for that;
    // reports a node that ended before it was stopped
    pub fn stop(&mut self, i: usize) -> Option<Ended> {
        match self.nodes[i].take()? {
            Hosted::Task(task) => {
                task.abort();
                match self.runtime.as_ref()?.block_on(task) {
                    Ok(()) => Some(Ended::Exited),
                    Err(error) if error.is_panic() => Some(Ended::Panicked),
                    Err(_) => None,
                }
            }
            Hosted::Thread { stop, thread } => {
                drop(stop);
                match thread.join() {
                    Ok(true) => Some(Ended::Exited),
                    Ok(false) => None,
                    Err(_) => Some(Ended::Panicked),
                }
            }
        }
    }

    pub fn shutdown(&mut self) {
        for i in 0..self.nodes.len() {
            let _ = self.stop(i);
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.shutdown();
    }
}
