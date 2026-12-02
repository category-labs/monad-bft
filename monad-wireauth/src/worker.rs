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
    io,
    net::SocketAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    thread,
};

use tokio::{
    runtime,
    sync::mpsc::{self, error::TrySendError},
};
use zeroize::Zeroizing;

use crate::{
    protocol::{
        handshake::HandshakeState,
        messages::{HandshakeInitiation, HandshakeResponse},
    },
    session::{
        initiator::{validate_handshake_response, ValidatedHandshakeResponse},
        responder::PreparedResponder,
        ResponderState, SessionError, SessionIndex,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lane {
    Cookie,
    Regular,
}

pub(crate) enum Request {
    Initiation {
        message: Box<HandshakeInitiation>,
        remote_addr: SocketAddr,
        psk: Zeroizing<[u8; 32]>,
        completed: mpsc::UnboundedSender<Completed>,
    },
    Response {
        index: SessionIndex,
        state: Box<HandshakeState>,
        message: Box<HandshakeResponse>,
        psk: Zeroizing<[u8; 32]>,
        completed: mpsc::UnboundedSender<Completed>,
    },
}

pub(crate) enum Completed {
    Initiation {
        remote_addr: SocketAddr,
        result: Result<Box<PreparedResponder>, SessionError>,
    },
    Response {
        index: SessionIndex,
        result: Result<ValidatedHandshakeResponse, (Box<HandshakeState>, SessionError)>,
    },
}

#[derive(Clone)]
pub struct HandshakeWorker(Queues);

#[derive(Clone)]
enum Queues {
    Inline { under_load: bool },
    Threads(Arc<Threads>),
}

struct Threads {
    lanes: Vec<Lanes>,
    next: AtomicUsize,
}

struct Lanes {
    cookie: mpsc::Sender<Request>,
    regular: mpsc::Sender<Request>,
}

type Receivers = (mpsc::Receiver<Request>, mpsc::Receiver<Request>);

impl HandshakeWorker {
    /// Starts a runtime with `workers` threads and one task per thread. Each task has a cookie
    /// and a regular queue of the given capacity.
    pub fn spawn(
        local_static_key: Arc<monad_secp::KeyPair>,
        workers: usize,
        cookie_capacity: usize,
        regular_capacity: usize,
    ) -> io::Result<Self> {
        assert!(workers > 0, "at least one handshake worker is required");
        let (worker, receivers) = Self::channels(workers, cookie_capacity, regular_capacity);
        let runtime = runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("wireauth-handshake")
            .build()?;
        let tasks: Vec<_> = receivers
            .into_iter()
            .map(|(cookie, regular)| runtime.spawn(run(local_static_key.clone(), cookie, regular)))
            .collect();
        thread::Builder::new()
            .name("wireauth-handshake-runtime".to_owned())
            .spawn(move || {
                runtime.block_on(async {
                    for task in tasks {
                        let _ = task.await;
                    }
                })
            })?;
        Ok(worker)
    }

    fn channels(
        workers: usize,
        cookie_capacity: usize,
        regular_capacity: usize,
    ) -> (Self, Vec<Receivers>) {
        let (lanes, receivers) = (0..workers)
            .map(|_| {
                let (cookie, cookie_requests) = mpsc::channel(cookie_capacity);
                let (regular, regular_requests) = mpsc::channel(regular_capacity);
                (
                    Lanes { cookie, regular },
                    (cookie_requests, regular_requests),
                )
            })
            .unzip();
        let threads = Threads {
            lanes,
            next: AtomicUsize::new(0),
        };
        (Self(Queues::Threads(Arc::new(threads))), receivers)
    }

    pub(crate) fn inline() -> Self {
        Self(Queues::Inline { under_load: false })
    }

    /// Processes handshakes on the calling thread and reports permanent load, so every
    /// handshake without a valid cookie is answered with a cookie reply. Intended for tests.
    pub fn inline_under_load() -> Self {
        Self(Queues::Inline { under_load: true })
    }

    /// Sends to the next worker in round-robin order, skipping workers whose queue is full.
    pub(crate) fn try_send(
        &self,
        lane: Lane,
        mut request: Request,
        local_static_key: &monad_secp::KeyPair,
    ) -> Result<(), Request> {
        let threads = match &self.0 {
            Queues::Inline { .. } => {
                process(local_static_key, &mut secp256k1::rand::rng(), request);
                return Ok(());
            }
            Queues::Threads(threads) => threads,
        };
        let workers = threads.lanes.len();
        let first = threads.next.fetch_add(1, Ordering::Relaxed);
        for offset in 0..workers {
            let lanes = &threads.lanes[(first + offset) % workers];
            let queue = match lane {
                Lane::Cookie => &lanes.cookie,
                Lane::Regular => &lanes.regular,
            };
            request = match queue.try_send(request) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(request) | TrySendError::Closed(request)) => request,
            };
        }
        Err(request)
    }

    /// True when the regular queues together are at least half full.
    pub(crate) fn is_under_load(&self) -> bool {
        let threads = match &self.0 {
            Queues::Inline { under_load } => return *under_load,
            Queues::Threads(threads) => threads,
        };
        let (queued, capacity) = threads
            .lanes
            .iter()
            .fold((0, 0), |(queued, capacity), lanes| {
                let max = lanes.regular.max_capacity();
                (queued + max - lanes.regular.capacity(), capacity + max)
            });
        queued >= capacity.div_ceil(2)
    }
}

async fn run(
    local_static_key: Arc<monad_secp::KeyPair>,
    mut cookie: mpsc::Receiver<Request>,
    mut regular: mpsc::Receiver<Request>,
) {
    loop {
        let request = tokio::select! {
            biased;
            Some(request) = cookie.recv() => request,
            Some(request) = regular.recv() => request,
            else => break,
        };
        process(&local_static_key, &mut secp256k1::rand::rng(), request);
    }
}

fn process(
    local_static_key: &monad_secp::KeyPair,
    rng: &mut (impl secp256k1::rand::Rng + secp256k1::rand::CryptoRng),
    request: Request,
) {
    match request {
        Request::Initiation {
            mut message,
            remote_addr,
            psk,
            completed,
        } => {
            let result = ResponderState::validate_init(local_static_key, &mut message)
                .map(|validated| Box::new(PreparedResponder::new(rng, &psk, validated)));
            let _ = completed.send(Completed::Initiation {
                remote_addr,
                result,
            });
        }
        Request::Response {
            index,
            state,
            mut message,
            psk,
            completed,
        } => {
            let result = validate_handshake_response(local_static_key, &psk, &state, &mut message)
                .map_err(|error| (state, error));
            let _ = completed.send(Completed::Response { index, result });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use secp256k1::rand::rng;

    use super::*;
    use crate::{
        config::Config,
        protocol::{crypto::verify_mac1, handshake::send_handshake_init},
    };

    fn initiation(port: u16, completed: &mpsc::UnboundedSender<Completed>) -> Request {
        Request::Initiation {
            message: Box::default(),
            remote_addr: SocketAddr::from(([127, 0, 0, 1], port)),
            psk: Zeroizing::new([0; 32]),
            completed: completed.clone(),
        }
    }

    #[test]
    fn worker_completes_both_handshake_directions() {
        let mut rng = rng();
        let config = Config::default();
        let initiator_key = Arc::new(monad_secp::KeyPair::generate(&mut rng));
        let responder_key = Arc::new(monad_secp::KeyPair::generate(&mut rng));
        let initiator_worker = HandshakeWorker::spawn(initiator_key.clone(), 1, 4, 4).unwrap();
        let responder_worker = HandshakeWorker::spawn(responder_key.clone(), 2, 4, 4).unwrap();
        let (completed, mut results) = mpsc::unbounded_channel();
        let remote_addr = SocketAddr::from(([127, 0, 0, 1], 9000));

        let (message, state) = send_handshake_init(
            &mut rng,
            SystemTime::now(),
            7,
            &initiator_key,
            &responder_key.pubkey(),
            None,
        );
        assert!(responder_worker
            .try_send(
                Lane::Regular,
                Request::Initiation {
                    message: Box::new(message),
                    remote_addr,
                    psk: config.psk.clone(),
                    completed: completed.clone(),
                },
                &responder_key,
            )
            .is_ok());
        let Some(Completed::Initiation {
            remote_addr: completed_addr,
            result: Ok(prepared),
        }) = results.blocking_recv()
        else {
            panic!("expected a prepared responder");
        };
        assert_eq!(completed_addr, remote_addr);
        assert_eq!(prepared.remote_public_key, initiator_key.pubkey());

        let (responder, _, response) = ResponderState::from_prepared(
            &mut rng,
            Duration::ZERO,
            &config,
            SessionIndex::new(9),
            None,
            *prepared,
            remote_addr,
        );
        assert_eq!(response.sender_index.get(), 9);
        assert_eq!(response.receiver_index.get(), 7);
        verify_mac1(&response, &initiator_key.pubkey().bytes_compressed()).unwrap();

        let mut forged = response.clone();
        forged.encrypted_nothing_tag[0] ^= 1;
        let mut state = Box::new(state);
        for (message, valid) in [(forged, false), (response, true)] {
            assert!(initiator_worker
                .try_send(
                    Lane::Cookie,
                    Request::Response {
                        index: SessionIndex::new(7),
                        state,
                        message: Box::new(message),
                        psk: config.psk.clone(),
                        completed: completed.clone(),
                    },
                    &initiator_key,
                )
                .is_ok());
            let Some(Completed::Response { index, result }) = results.blocking_recv() else {
                panic!("expected a response result");
            };
            assert_eq!(index, SessionIndex::new(7));
            match result {
                Ok(_) => {
                    assert!(valid);
                    break;
                }
                Err((returned, _)) => {
                    assert!(!valid);
                    state = returned;
                }
            }
        }
        assert_eq!(responder.transport.remote_index, SessionIndex::new(7));
    }

    #[test]
    fn cookie_lane_is_served_first() {
        let key = Arc::new(monad_secp::KeyPair::generate(&mut rng()));
        let (worker, mut receivers) = HandshakeWorker::channels(1, 4, 4);
        let (cookie, regular) = receivers.pop().unwrap();
        let (completed, mut results) = mpsc::unbounded_channel();
        for port in [1, 2] {
            assert!(worker
                .try_send(Lane::Regular, initiation(port, &completed), &key)
                .is_ok());
        }
        assert!(worker
            .try_send(Lane::Cookie, initiation(3, &completed), &key)
            .is_ok());
        drop((worker, completed));

        runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(run(key, cookie, regular));

        let mut order = Vec::new();
        while let Ok(Completed::Initiation { remote_addr, .. }) = results.try_recv() {
            order.push(remote_addr.port());
        }
        assert_eq!(order, [3, 1, 2]);
    }

    #[test]
    fn under_load_when_regular_lane_is_half_full() {
        let (worker, _receivers) = HandshakeWorker::channels(1, 2, 4);
        let key = monad_secp::KeyPair::generate(&mut rng());
        let (completed, _results) = mpsc::unbounded_channel();

        for port in [1, 2] {
            assert!(worker
                .try_send(Lane::Cookie, initiation(port, &completed), &key)
                .is_ok());
        }
        assert!(worker
            .try_send(Lane::Cookie, initiation(3, &completed), &key)
            .is_err());
        assert!(!worker.is_under_load());

        assert!(worker
            .try_send(Lane::Regular, initiation(4, &completed), &key)
            .is_ok());
        assert!(!worker.is_under_load());
        assert!(worker
            .try_send(Lane::Regular, initiation(5, &completed), &key)
            .is_ok());
        assert!(worker.is_under_load());
    }

    #[test]
    fn requests_are_spread_round_robin_and_skip_full_workers() {
        let (worker, mut receivers) = HandshakeWorker::channels(2, 1, 4);
        let key = monad_secp::KeyPair::generate(&mut rng());
        let (completed, _results) = mpsc::unbounded_channel();
        let port = |request: Request| match request {
            Request::Initiation { remote_addr, .. } => remote_addr.port(),
            Request::Response { .. } => unreachable!(),
        };

        for port in [1, 2, 3] {
            assert!(worker
                .try_send(Lane::Regular, initiation(port, &completed), &key)
                .is_ok());
        }
        assert!(!worker.is_under_load());
        assert!(worker
            .try_send(Lane::Regular, initiation(4, &completed), &key)
            .is_ok());
        assert!(worker.is_under_load());
        let mut regular_ports: Vec<Vec<u16>> = receivers
            .iter_mut()
            .map(|(_, regular)| {
                std::iter::from_fn(|| regular.try_recv().ok())
                    .map(port)
                    .collect()
            })
            .collect();
        assert_eq!(regular_ports, [vec![1, 3], vec![2, 4]]);
        assert!(!worker.is_under_load());

        for port in [5, 6] {
            assert!(worker
                .try_send(Lane::Cookie, initiation(port, &completed), &key)
                .is_ok());
        }
        assert!(worker
            .try_send(Lane::Cookie, initiation(7, &completed), &key)
            .is_err());
        regular_ports = receivers
            .iter_mut()
            .map(|(cookie, _)| {
                std::iter::from_fn(|| cookie.try_recv().ok())
                    .map(port)
                    .collect()
            })
            .collect();
        assert_eq!(regular_ports, [vec![5], vec![6]]);
    }
}
