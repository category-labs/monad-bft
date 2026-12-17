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

//! The UDP mux: it owns every validator's configured wire address, so a
//! frame it forwards from node i's socket passes the receiver's
//! source-address check. Per link it counts what it received, delivered and
//! dropped, and it measures its own release lag: the actual send time
//! against the scheduled one (the kernel receive timestamp plus any delay).

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap},
    io, mem,
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    os::fd::AsRawFd as _,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

use monad_pq_node::{transport::HEADER_LEN, wire::FRAGMENT_MARKER};

use crate::timeline::unix_nanos;

const CADENCE: u8 = 1;
const KINDS: usize = 6;
const KIND_NAMES: [&str; KINDS] = [
    "other",
    "cadence",
    "chunk",
    "chunk_request",
    "tx",
    "cadence_fragment",
];

#[derive(Clone, Copy, Debug)]
pub struct Frame {
    pub from: usize,
    pub to: usize,
    pub kind: u8,
    pub fragment: Option<(u32, u8, u8)>,
    pub len: usize,
}

pub enum Verdict {
    Deliver,
    Drop,
    Delay(Duration),
}

pub type Rule = Arc<dyn Fn(&Frame) -> Verdict + Send + Sync>;

#[derive(Default)]
pub struct LinkStats {
    pub received: AtomicU64,
    pub delivered: AtomicU64,
    pub dropped: AtomicU64,
    pub delayed: AtomicU64,
    pub fragments_delivered: AtomicU64,
    pub first_fragments_delivered: AtomicU64,
    pub send_errors: AtomicU64,
}

pub struct Shared {
    pub n: usize,
    sockets: Vec<UdpSocket>,
    nodes: Vec<SocketAddr>,
    by_port: HashMap<u16, usize>,
    pub links: Vec<LinkStats>,
    pub unknown_source: AtomicU64,
    pub recv_errors: AtomicU64,
    pub by_kind: [(AtomicU64, AtomicU64); KINDS],
    rule: Option<Rule>,
    stopped: AtomicBool,
    frozen: AtomicBool,
    delayed: Mutex<BinaryHeap<Reverse<Delayed>>>,
    wake: Condvar,
}

struct Delayed {
    release_ns: u128,
    from: usize,
    to: usize,
    bytes: Vec<u8>,
}

impl PartialEq for Delayed {
    fn eq(&self, other: &Self) -> bool {
        self.release_ns == other.release_ns
    }
}
impl Eq for Delayed {}
impl PartialOrd for Delayed {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Delayed {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.release_ns.cmp(&other.release_ns)
    }
}

pub struct Mux {
    pub shared: Arc<Shared>,
    threads: Vec<JoinHandle<Vec<u32>>>,
}

pub struct MuxReport {
    pub lag_us: Vec<u32>,
    pub totals: serde_json::Value,
    pub links: Vec<serde_json::Value>,
}

fn parse(bytes: &[u8]) -> (u8, Option<(u32, u8, u8)>) {
    let kind = bytes.get(HEADER_LEN - 1).copied().unwrap_or(0);
    let payload = bytes.get(HEADER_LEN..).unwrap_or(&[]);
    let fragment =
        (kind == CADENCE && payload.len() > 7 && payload[0] == FRAGMENT_MARKER).then(|| {
            let id = u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]]);
            (id, payload[5], payload[6])
        });
    (kind, fragment)
}

fn enable_timestamps(socket: &UdpSocket) -> io::Result<()> {
    let on: libc::c_int = 1;
    // SAFETY: a valid fd and a c_int option value of the given size
    let rc = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMPNS,
            (&on as *const libc::c_int).cast(),
            mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

// (len, source port, kernel receive time in unix ns)
fn recv_stamped(socket: &UdpSocket, buf: &mut [u8]) -> io::Result<(usize, u16, Option<u128>)> {
    // SAFETY: zeroed C structs, filled in by recvmsg below
    let mut addr: libc::sockaddr_in = unsafe { mem::zeroed() };
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr().cast(),
        iov_len: buf.len(),
    };
    let mut control = [0u64; 16];
    // SAFETY: zeroed msghdr, every pointer set below to live buffers
    let mut msg: libc::msghdr = unsafe { mem::zeroed() };
    msg.msg_name = (&mut addr as *mut libc::sockaddr_in).cast();
    msg.msg_namelen = mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = mem::size_of_val(&control);
    // SAFETY: msg points at live buffers for the duration of the call
    let len = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut msg, 0) };
    if len < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut stamp = None;
    // SAFETY: walking the control buffer recvmsg filled, with the libc macros
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_TIMESTAMPNS
            {
                let ts: libc::timespec = std::ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast());
                stamp = Some(ts.tv_sec as u128 * 1_000_000_000 + ts.tv_nsec as u128);
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }
    Ok((len as usize, u16::from_be(addr.sin_port), stamp))
}

impl Shared {
    pub fn link(&self, from: usize, to: usize) -> &LinkStats {
        &self.links[from * self.n + to]
    }

    // stop forwarding and counting, so counters and the nodes' taps settle
    pub fn freeze(&self) {
        self.frozen.store(true, Ordering::SeqCst);
    }

    fn send(&self, from: usize, to: usize, bytes: &[u8], scheduled_ns: u128, lag: &mut Vec<u32>) {
        let link = self.link(from, to);
        match self.sockets[from].send_to(bytes, self.nodes[to]) {
            Ok(_) => {
                link.delivered.fetch_add(1, Ordering::Relaxed);
                let (_, fragment) = parse(bytes);
                if let Some((_, idx, _)) = fragment {
                    link.fragments_delivered.fetch_add(1, Ordering::Relaxed);
                    link.first_fragments_delivered
                        .fetch_add(u64::from(idx == 0), Ordering::Relaxed);
                }
                let late = unix_nanos().saturating_sub(scheduled_ns) / 1_000;
                lag.push(u32::try_from(late).unwrap_or(u32::MAX));
            }
            Err(_) => {
                link.send_errors.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn receive_loop(&self, to: usize) -> Vec<u32> {
        let mut lag = Vec::new();
        let mut buf = vec![0u8; 2048];
        let socket = &self.sockets[to];
        while !self.stopped.load(Ordering::Relaxed) {
            let (len, port, stamp) = match recv_stamped(socket, &mut buf) {
                Ok(received) => received,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => {
                    self.recv_errors.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
            };
            if self.frozen.load(Ordering::Relaxed) {
                continue;
            }
            let Some(&from) = self.by_port.get(&port) else {
                self.unknown_source.fetch_add(1, Ordering::Relaxed);
                continue;
            };
            let arrived = stamp.unwrap_or_else(unix_nanos);
            let bytes = &buf[..len];
            let (kind, fragment) = parse(bytes);
            let frame = Frame {
                from,
                to,
                kind,
                fragment,
                len,
            };
            let link = self.link(from, to);
            link.received.fetch_add(1, Ordering::Relaxed);
            let slot = if fragment.is_some() {
                KINDS - 1
            } else if (1..=4).contains(&kind) {
                usize::from(kind)
            } else {
                0
            };
            let (kind_frames, kind_bytes) = &self.by_kind[slot];
            kind_frames.fetch_add(1, Ordering::Relaxed);
            kind_bytes.fetch_add(len as u64, Ordering::Relaxed);
            let verdict = self
                .rule
                .as_ref()
                .map_or(Verdict::Deliver, |rule| rule(&frame));
            match verdict {
                Verdict::Deliver => self.send(from, to, bytes, arrived, &mut lag),
                Verdict::Drop => {
                    link.dropped.fetch_add(1, Ordering::Relaxed);
                }
                Verdict::Delay(delay) => {
                    link.delayed.fetch_add(1, Ordering::Relaxed);
                    let delayed = Delayed {
                        release_ns: arrived + delay.as_nanos(),
                        from,
                        to,
                        bytes: bytes.to_vec(),
                    };
                    self.delayed
                        .lock()
                        .expect("delay lock")
                        .push(Reverse(delayed));
                    self.wake.notify_one();
                }
            }
        }
        lag
    }

    fn delay_loop(&self) -> Vec<u32> {
        let mut lag = Vec::new();
        let mut queue = self.delayed.lock().expect("delay lock");
        while !self.stopped.load(Ordering::Relaxed) {
            let now = unix_nanos();
            match queue.peek() {
                Some(Reverse(next)) if next.release_ns <= now => {
                    let Reverse(next) = queue.pop().expect("peeked");
                    drop(queue);
                    if !self.frozen.load(Ordering::Relaxed) {
                        self.send(next.from, next.to, &next.bytes, next.release_ns, &mut lag);
                    }
                    queue = self.delayed.lock().expect("delay lock");
                }
                Some(Reverse(next)) => {
                    let wait = Duration::from_nanos((next.release_ns - now) as u64);
                    queue = self.wake.wait_timeout(queue, wait).expect("delay lock").0;
                }
                None => {
                    queue = self
                        .wake
                        .wait_timeout(queue, Duration::from_millis(20))
                        .expect("delay lock")
                        .0;
                }
            }
        }
        lag
    }
}

impl Mux {
    // wire[i]: node i's configured address, owned here; nodes[i]: where node i listens
    pub fn start(
        wire: &[SocketAddrV4],
        nodes: &[SocketAddr],
        rule: Option<Rule>,
    ) -> io::Result<Self> {
        let n = wire.len();
        let sockets = wire
            .iter()
            .map(|address| {
                let socket = UdpSocket::bind(address)?;
                socket.set_read_timeout(Some(Duration::from_millis(20)))?;
                enable_timestamps(&socket)?;
                Ok(socket)
            })
            .collect::<io::Result<Vec<_>>>()?;
        let by_port = nodes
            .iter()
            .enumerate()
            .map(|(i, a)| (a.port(), i))
            .collect();
        let shared = Arc::new(Shared {
            n,
            sockets,
            nodes: nodes.to_vec(),
            by_port,
            links: (0..n * n).map(|_| LinkStats::default()).collect(),
            unknown_source: AtomicU64::new(0),
            recv_errors: AtomicU64::new(0),
            by_kind: Default::default(),
            rule,
            stopped: AtomicBool::new(false),
            frozen: AtomicBool::new(false),
            delayed: Mutex::new(BinaryHeap::new()),
            wake: Condvar::new(),
        });
        let mut threads = Vec::new();
        for to in 0..n {
            let shared = shared.clone();
            threads.push(std::thread::spawn(move || shared.receive_loop(to)));
        }
        let delay = shared.clone();
        threads.push(std::thread::spawn(move || delay.delay_loop()));
        Ok(Self { shared, threads })
    }

    pub fn local_ports(&self) -> Vec<u16> {
        self.shared
            .sockets
            .iter()
            .filter_map(|s| s.local_addr().ok().map(|a| a.port()))
            .collect()
    }

    pub fn stop(self) -> MuxReport {
        let shared = &self.shared;
        let load = |a: &AtomicU64| a.load(Ordering::SeqCst);
        let mut links = Vec::new();
        let mut totals = [0u64; 7];
        for from in 0..shared.n {
            for to in 0..shared.n {
                let l = shared.link(from, to);
                let row = [
                    load(&l.received),
                    load(&l.delivered),
                    load(&l.dropped),
                    load(&l.delayed),
                    load(&l.fragments_delivered),
                    load(&l.first_fragments_delivered),
                    load(&l.send_errors),
                ];
                for (total, v) in totals.iter_mut().zip(row) {
                    *total += v;
                }
                if row[0] > 0 {
                    links.push(serde_json::json!({
                        "from": from, "to": to, "received": row[0], "delivered": row[1],
                        "dropped": row[2], "delayed": row[3], "fragments_delivered": row[4],
                        "first_fragments_delivered": row[5], "send_errors": row[6],
                    }));
                }
            }
        }
        let by_kind: serde_json::Map<String, serde_json::Value> = KIND_NAMES
            .iter()
            .zip(&shared.by_kind)
            .map(|(name, (frames, bytes))| {
                (
                    name.to_string(),
                    serde_json::json!({"frames": load(frames), "bytes": load(bytes)}),
                )
            })
            .collect();
        let totals = serde_json::json!({
            "received": totals[0], "delivered": totals[1], "dropped": totals[2],
            "delayed": totals[3], "fragments_delivered": totals[4], "send_errors": totals[6],
            "unknown_source": load(&shared.unknown_source), "recv_errors": load(&shared.recv_errors),
            "by_kind": by_kind,
        });
        self.shared.stopped.store(true, Ordering::SeqCst);
        self.shared.wake.notify_all();
        let mut lag_us = Vec::new();
        for thread in self.threads {
            lag_us.extend(thread.join().unwrap_or_default());
        }
        MuxReport {
            lag_us,
            totals,
            links,
        }
    }
}
