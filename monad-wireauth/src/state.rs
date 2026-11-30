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
    collections::{BTreeSet, HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};

use lru::LruCache;
use monad_executor::ExecutorMetrics;

use crate::{
    error::{Error, Result},
    metrics::{init_state_executor_metrics, MetricNames},
    protocol::tai64::Tai64N,
    session::{InitiatorState, ResponderState, SessionIndex, TransportState},
};

/// Stores up to 2 sessions per role (initiator or responder) to handle network reordering.
/// When a new session is established, the previous one is kept so that in-flight packets
/// encrypted with the old session can still be decrypted. Only when a 3rd session arrives
/// is the oldest one evicted. During planned rekey, the previous session will be evicted
/// shortly after rekey completes due to `max_session_duration` (6h5m) exceeding
/// `rekey_interval` (6h). See `tests::test_reordered_data_packet_after_reinit`.
#[derive(Default)]
struct RoleSessions {
    current: Option<(SessionIndex, Duration)>,
    previous: Option<(SessionIndex, Duration)>,
}

impl RoleSessions {
    fn push(&mut self, session_id: SessionIndex, created: Duration) -> Option<SessionIndex> {
        let evicted = self.previous.map(|(id, _)| id);
        self.previous = self.current.take();
        self.current = Some((session_id, created));
        evicted
    }

    fn remove(&mut self, session_id: SessionIndex) {
        if self.current.map(|(id, _)| id) == Some(session_id) {
            self.current = self.previous.take();
        } else if self.previous.map(|(id, _)| id) == Some(session_id) {
            self.previous = None;
        }
    }

    fn is_empty(&self) -> bool {
        self.current.is_none() && self.previous.is_none()
    }

    fn iter(&self) -> impl Iterator<Item = (SessionIndex, Duration)> + '_ {
        self.current.into_iter().chain(self.previous)
    }
}

#[derive(Default)]
struct EstablishedSessions {
    initiator: RoleSessions,
    responder: RoleSessions,
}

impl EstablishedSessions {
    fn get_latest(&self) -> Option<SessionIndex> {
        match (self.initiator.current, self.responder.current) {
            (Some((id0, ts0)), Some((id1, ts1))) => {
                if ts0 >= ts1 {
                    Some(id0)
                } else {
                    Some(id1)
                }
            }
            (Some((id, _)), None) => Some(id),
            (None, Some((id, _))) => Some(id),
            (None, None) => None,
        }
    }

    fn is_empty(&self) -> bool {
        self.initiator.is_empty() && self.responder.is_empty()
    }
}

pub(crate) struct SessionIndexReservation<'a, M> {
    state: &'a mut State<M>,
    index: SessionIndex,
}

impl<M> SessionIndexReservation<'_, M> {
    pub(crate) fn index(&self) -> SessionIndex {
        self.index
    }

    pub(crate) fn commit(self) {
        self.state.next_session_index = self.index;
        self.state.next_session_index.increment();
        self.state.allocated_indices.insert(self.index);
        self.state
            .metrics
            .gauge(self.state.metric_names.state_allocated_indices)
            .set(self.state.allocated_indices.len() as u64);
    }
}

pub struct State<M = ()> {
    initiating_sessions: HashMap<SessionIndex, InitiatorState<M>>,
    responding_sessions: HashMap<SessionIndex, ResponderState>,
    transport_sessions: HashMap<SessionIndex, TransportState>,
    cookies_by_public_key: LruCache<monad_secp::PubKey, [u8; 16]>,
    last_established_session_by_public_key: HashMap<monad_secp::PubKey, EstablishedSessions>,
    last_established_session_by_socket: HashMap<SocketAddr, EstablishedSessions>,
    allocated_indices: HashSet<SessionIndex>,
    next_session_index: SessionIndex,
    initiated_session_by_peer: HashMap<monad_secp::PubKey, SessionIndex>,
    accepted_sessions_by_peer: BTreeSet<(monad_secp::PubKey, SessionIndex)>,
    ip_session_counts: HashMap<IpAddr, usize>,
    // Count transports per (IP, public key); only the last removal frees a peer allowance.
    established_peers_by_ip: HashMap<IpAddr, HashMap<monad_secp::PubKey, usize>>,
    prioritized_keys: HashSet<monad_secp::PubKey>,
    prioritized_transports: usize,
    prioritized_responders: usize,
    total_sessions: usize,
    max_transport_sessions: usize,
    max_established_peers_per_ip: usize,
    metrics: ExecutorMetrics,
    metric_names: &'static MetricNames,
}

impl<M> State<M> {
    #[cfg(test)]
    pub fn new_with_metadata(
        metric_names: &'static MetricNames,
        cookie_cache_capacity: usize,
    ) -> Self {
        Self::with_limits(metric_names, cookie_cache_capacity, usize::MAX, usize::MAX)
    }

    pub(crate) fn with_limits(
        metric_names: &'static MetricNames,
        cookie_cache_capacity: usize,
        max_transport_sessions: usize,
        max_established_peers_per_ip: usize,
    ) -> Self {
        Self {
            initiating_sessions: HashMap::new(),
            responding_sessions: HashMap::new(),
            transport_sessions: HashMap::new(),
            cookies_by_public_key: LruCache::new(
                NonZeroUsize::new(cookie_cache_capacity)
                    .expect("cookie_cache_capacity must be nonzero"),
            ),
            last_established_session_by_public_key: HashMap::new(),
            last_established_session_by_socket: HashMap::new(),
            allocated_indices: HashSet::new(),
            next_session_index: SessionIndex::new(0),
            initiated_session_by_peer: HashMap::new(),
            accepted_sessions_by_peer: BTreeSet::new(),
            ip_session_counts: HashMap::new(),
            established_peers_by_ip: HashMap::new(),
            prioritized_keys: HashSet::new(),
            prioritized_transports: 0,
            prioritized_responders: 0,
            total_sessions: 0,
            max_transport_sessions,
            max_established_peers_per_ip,
            metrics: init_state_executor_metrics(metric_names),
            metric_names,
        }
    }

    pub fn metrics(&self) -> &ExecutorMetrics {
        &self.metrics
    }

    #[cfg(test)]
    pub fn get_transport(&self, session_index: &SessionIndex) -> Option<&TransportState> {
        self.transport_sessions.get(session_index)
    }

    pub fn get_transport_mut(
        &mut self,
        session_index: &SessionIndex,
    ) -> Option<&mut TransportState> {
        self.transport_sessions.get_mut(session_index)
    }

    pub fn has_transport_by_public_key(&self, public_key: &monad_secp::PubKey) -> bool {
        self.last_established_session_by_public_key
            .get(public_key)
            .and_then(|sessions| sessions.get_latest())
            .map(|session_id| self.transport_sessions.contains_key(&session_id))
            .unwrap_or(false)
    }

    pub fn has_any_session_by_public_key(&self, public_key: &monad_secp::PubKey) -> bool {
        if self.has_transport_by_public_key(public_key) {
            return true;
        }

        if self.initiated_session_by_peer.contains_key(public_key) {
            return true;
        }

        self.accepted_sessions_by_peer
            .range((*public_key, SessionIndex::new(0))..=(*public_key, SessionIndex::new(u32::MAX)))
            .next()
            .is_some()
    }

    pub fn has_initiator_session_by_public_key(&self, public_key: &monad_secp::PubKey) -> bool {
        self.initiated_session_by_peer.contains_key(public_key)
    }

    pub fn has_initiator_session_by_socket_and_public_key(
        &self,
        socket_addr: &SocketAddr,
        public_key: &monad_secp::PubKey,
    ) -> bool {
        self.initiated_session_by_peer
            .get(public_key)
            .and_then(|session_id| self.initiating_sessions.get(session_id))
            .map(|initiator| initiator.remote_addr == *socket_addr)
            .unwrap_or(false)
    }

    pub fn has_transport_by_socket(&self, socket_addr: &SocketAddr) -> bool {
        self.last_established_session_by_socket
            .get(socket_addr)
            .and_then(|sessions| sessions.get_latest())
            .map(|session_id| self.transport_sessions.contains_key(&session_id))
            .unwrap_or(false)
    }

    pub fn has_transport_by_socket_and_public_key(
        &self,
        socket_addr: &SocketAddr,
        public_key: &monad_secp::PubKey,
    ) -> bool {
        self.last_established_session_by_socket
            .get(socket_addr)
            .and_then(|sessions| sessions.get_latest())
            .and_then(|session_id| self.transport_sessions.get(&session_id))
            .map(|transport| &transport.remote_public_key == public_key)
            .unwrap_or(false)
    }

    pub fn get_transport_by_public_key(
        &mut self,
        public_key: &monad_secp::PubKey,
    ) -> Option<&mut TransportState> {
        let session_id = self
            .last_established_session_by_public_key
            .get(public_key)
            .and_then(|sessions| sessions.get_latest())?;
        self.transport_sessions.get_mut(&session_id)
    }

    pub fn get_socket_by_public_key(&self, public_key: &monad_secp::PubKey) -> Option<SocketAddr> {
        let session_id = self
            .last_established_session_by_public_key
            .get(public_key)
            .and_then(|sessions| sessions.get_latest())?;
        self.transport_sessions
            .get(&session_id)
            .map(|t| t.remote_addr)
    }

    pub fn get_transport_by_socket(
        &mut self,
        socket_addr: &SocketAddr,
    ) -> Option<&mut TransportState> {
        let session_id = self
            .last_established_session_by_socket
            .get(socket_addr)
            .and_then(|sessions| sessions.get_latest())?;
        self.transport_sessions.get_mut(&session_id)
    }

    pub(crate) fn reserve_session_index(&mut self) -> Option<SessionIndexReservation<'_, M>> {
        let start_index = self.next_session_index;
        let mut candidate = self.next_session_index;

        loop {
            if !self.allocated_indices.contains(&candidate) {
                return Some(SessionIndexReservation {
                    state: self,
                    index: candidate,
                });
            }

            candidate.increment();
            if candidate == start_index {
                return None;
            }
        }
    }

    pub fn insert_transport(
        &mut self,
        session_id: SessionIndex,
        transport: TransportState,
    ) -> Result<()> {
        let remote_public_key = &transport.remote_public_key;
        let remote_addr = transport.remote_addr;
        let created = transport.created;
        let is_initiator = transport.is_initiator;

        let prioritized = self.is_prioritized(remote_public_key);
        let replaces_previous = prioritized
            && self
                .last_established_session_by_public_key
                .get(remote_public_key)
                .and_then(|sessions| {
                    if is_initiator {
                        sessions.initiator.previous
                    } else {
                        sessions.responder.previous
                    }
                })
                .is_some_and(|(index, _)| self.transport_sessions.contains_key(&index));

        // Check both limits before changing session indexes or evicting older transports.
        if (self.transport_sessions.len() >= self.max_transport_sessions && !replaces_previous)
            || (!prioritized && self.ordinary_transport_full(self.max_transport_sessions))
        {
            return Err(Error::TooManyTransportSessions {
                limit: self.max_transport_sessions,
            });
        }
        if !self.can_establish_peer(&remote_addr.ip(), remote_public_key) {
            return Err(Error::TooManyEstablishedPeersForIp {
                ip: remote_addr.ip(),
                limit: self.max_established_peers_per_ip,
            });
        }

        if is_initiator {
            self.metrics
                .gauge(self.metric_names.state_session_established_initiator)
                .inc();
            self.initiating_sessions.remove(&session_id);
            self.metrics
                .gauge(self.metric_names.state_initiating_sessions)
                .set(self.initiating_sessions.len() as u64);
        } else {
            self.metrics
                .gauge(self.metric_names.state_session_established_responder)
                .inc();
            self.remove_responder(&session_id);
            self.metrics
                .gauge(self.metric_names.state_responding_sessions)
                .set(self.responding_sessions.len() as u64);
        }

        let mut evicted_sessions = Vec::new();

        let sessions = self
            .last_established_session_by_public_key
            .entry(*remote_public_key)
            .or_default();

        let evicted = if is_initiator {
            sessions.initiator.push(session_id, created)
        } else {
            sessions.responder.push(session_id, created)
        };
        if let Some(evicted_id) = evicted {
            evicted_sessions.push(evicted_id);
        }
        self.metrics
            .gauge(self.metric_names.state_sessions_by_public_key)
            .set(self.last_established_session_by_public_key.len() as u64);

        let sessions = self
            .last_established_session_by_socket
            .entry(remote_addr)
            .or_default();

        let evicted = if is_initiator {
            sessions.initiator.push(session_id, created)
        } else {
            sessions.responder.push(session_id, created)
        };
        if let Some(evicted_id) = evicted {
            if !evicted_sessions.contains(&evicted_id) {
                evicted_sessions.push(evicted_id);
            }
        }
        self.metrics
            .gauge(self.metric_names.state_sessions_by_socket)
            .set(self.last_established_session_by_socket.len() as u64);

        for evicted_session_id in evicted_sessions {
            if let Some(session) = self.transport_sessions.get(&evicted_session_id) {
                let evicted_remote_public_key = session.remote_public_key;
                let evicted_remote_addr = session.remote_addr;
                self.terminate_session(
                    evicted_session_id,
                    &evicted_remote_public_key,
                    evicted_remote_addr,
                );
            }
        }

        *self
            .established_peers_by_ip
            .entry(remote_addr.ip())
            .or_default()
            .entry(*remote_public_key)
            .or_insert(0) += 1;
        self.transport_sessions.insert(session_id, transport);
        self.prioritized_transports += usize::from(prioritized);
        self.metrics
            .gauge(self.metric_names.state_transport_sessions)
            .set(self.transport_sessions.len() as u64);
        Ok(())
    }

    pub(crate) fn terminate_session(
        &mut self,
        session_id: SessionIndex,
        remote_public_key: &monad_secp::PubKey,
        remote_addr: SocketAddr,
    ) {
        self.metrics
            .gauge(self.metric_names.state_session_terminated)
            .inc();

        if let Some(count) = self.ip_session_counts.get_mut(&remote_addr.ip()) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.ip_session_counts.remove(&remote_addr.ip());
                self.metrics
                    .gauge(self.metric_names.state_ip_session_counts_size)
                    .set(self.ip_session_counts.len() as u64);
            }
        }
        self.total_sessions = self.total_sessions.saturating_sub(1);
        self.metrics
            .gauge(self.metric_names.state_total_sessions)
            .set(self.total_sessions as u64);

        let transport = self.transport_sessions.remove(&session_id);
        self.metrics
            .gauge(self.metric_names.state_transport_sessions)
            .set(self.transport_sessions.len() as u64);
        if let Some(initiator) = self.initiating_sessions.remove(&session_id) {
            self.metrics
                .gauge(self.metric_names.initiator_messages_dropped_from_buffer)
                .add(initiator.buffered_message_count() as u64);
        }
        self.metrics
            .gauge(self.metric_names.state_initiating_sessions)
            .set(self.initiating_sessions.len() as u64);
        self.remove_responder(&session_id);
        self.metrics
            .gauge(self.metric_names.state_responding_sessions)
            .set(self.responding_sessions.len() as u64);
        self.allocated_indices.remove(&session_id);
        self.metrics
            .gauge(self.metric_names.state_allocated_indices)
            .set(self.allocated_indices.len() as u64);

        if let Some(transport) = transport {
            self.prioritized_transports -= usize::from(self.is_prioritized(remote_public_key));
            let peers = self
                .established_peers_by_ip
                .get_mut(&remote_addr.ip())
                .expect("transport IP must be tracked");
            let count = peers
                .get_mut(remote_public_key)
                .expect("transport peer must be tracked");
            *count = (*count)
                .checked_sub(1)
                .expect("established peer count underflow");
            if *count == 0 {
                peers.remove(remote_public_key);
            }
            if peers.is_empty() {
                self.established_peers_by_ip.remove(&remote_addr.ip());
            }

            if let Some(sessions) = self
                .last_established_session_by_socket
                .get_mut(&remote_addr)
            {
                if transport.is_initiator {
                    sessions.initiator.remove(session_id);
                } else {
                    sessions.responder.remove(session_id);
                }

                if sessions.is_empty() {
                    self.last_established_session_by_socket.remove(&remote_addr);
                    self.metrics
                        .gauge(self.metric_names.state_sessions_by_socket)
                        .set(self.last_established_session_by_socket.len() as u64);
                }
            }

            if let Some(sessions) = self
                .last_established_session_by_public_key
                .get_mut(remote_public_key)
            {
                if transport.is_initiator {
                    sessions.initiator.remove(session_id);
                } else {
                    sessions.responder.remove(session_id);
                }

                if sessions.is_empty() {
                    self.last_established_session_by_public_key
                        .remove(remote_public_key);
                    self.metrics
                        .gauge(self.metric_names.state_sessions_by_public_key)
                        .set(self.last_established_session_by_public_key.len() as u64);
                }
            }
        }

        if let Some(&initiated_id) = self.initiated_session_by_peer.get(remote_public_key) {
            if initiated_id == session_id {
                self.initiated_session_by_peer.remove(remote_public_key);
                self.metrics
                    .gauge(self.metric_names.state_initiated_session_by_peer_size)
                    .set(self.initiated_session_by_peer.len() as u64);
            }
        }

        self.accepted_sessions_by_peer
            .remove(&(*remote_public_key, session_id));
        self.metrics
            .gauge(self.metric_names.state_accepted_sessions_by_peer_size)
            .set(self.accepted_sessions_by_peer.len() as u64);
    }

    #[cfg(test)]
    pub fn get_initiator(&self, session_index: &SessionIndex) -> Option<&InitiatorState<M>> {
        self.initiating_sessions.get(session_index)
    }

    pub fn get_initiator_mut(
        &mut self,
        session_index: &SessionIndex,
    ) -> Option<&mut InitiatorState<M>> {
        self.initiating_sessions.get_mut(session_index)
    }

    pub fn get_initiator_by_public_key_mut(
        &mut self,
        public_key: &monad_secp::PubKey,
    ) -> Option<&mut InitiatorState<M>> {
        let session_id = self.initiated_session_by_peer.get(public_key)?;
        self.initiating_sessions.get_mut(session_id)
    }

    #[cfg(test)]
    pub fn get_responder(&self, session_index: &SessionIndex) -> Option<&ResponderState> {
        self.responding_sessions.get(session_index)
    }

    pub fn get_responder_mut(
        &mut self,
        session_index: &SessionIndex,
    ) -> Option<&mut ResponderState> {
        self.responding_sessions.get_mut(session_index)
    }

    pub fn remove_initiator(&mut self, session_index: &SessionIndex) -> Option<InitiatorState<M>> {
        let session = self.initiating_sessions.remove(session_index)?;
        self.metrics
            .gauge(self.metric_names.state_initiating_sessions)
            .set(self.initiating_sessions.len() as u64);
        let remote_public_key = session.remote_public_key;
        if let Some(&stored_session_index) = self.initiated_session_by_peer.get(&remote_public_key)
        {
            if stored_session_index == *session_index {
                self.initiated_session_by_peer.remove(&remote_public_key);
                self.metrics
                    .gauge(self.metric_names.state_initiated_session_by_peer_size)
                    .set(self.initiated_session_by_peer.len() as u64);
            }
        }
        Some(session)
    }

    pub fn remove_responder(&mut self, session_index: &SessionIndex) -> Option<ResponderState> {
        let session = self.responding_sessions.remove(session_index)?;
        self.prioritized_responders -= usize::from(self.is_prioritized(&session.remote_public_key));
        self.metrics
            .gauge(self.metric_names.state_responding_sessions)
            .set(self.responding_sessions.len() as u64);
        let remote_public_key = session.remote_public_key;
        self.accepted_sessions_by_peer
            .remove(&(remote_public_key, *session_index));
        self.metrics
            .gauge(self.metric_names.state_accepted_sessions_by_peer_size)
            .set(self.accepted_sessions_by_peer.len() as u64);
        Some(session)
    }

    pub fn insert_initiator(
        &mut self,
        session_index: SessionIndex,
        session: InitiatorState<M>,
        remote_key: monad_secp::PubKey,
    ) {
        let remote_addr = session.remote_addr;
        self.initiating_sessions.insert(session_index, session);
        self.metrics
            .gauge(self.metric_names.state_initiating_sessions)
            .set(self.initiating_sessions.len() as u64);
        self.initiated_session_by_peer
            .insert(remote_key, session_index);
        self.metrics
            .gauge(self.metric_names.state_initiated_session_by_peer_size)
            .set(self.initiated_session_by_peer.len() as u64);
        *self.ip_session_counts.entry(remote_addr.ip()).or_insert(0) += 1;
        self.metrics
            .gauge(self.metric_names.state_ip_session_counts_size)
            .set(self.ip_session_counts.len() as u64);
        self.total_sessions += 1;
        self.metrics
            .gauge(self.metric_names.state_total_sessions)
            .set(self.total_sessions as u64);
        self.metrics
            .gauge(self.metric_names.state_session_index_allocated)
            .inc();
    }

    pub fn insert_responder(
        &mut self,
        session_index: SessionIndex,
        session: ResponderState,
        remote_key: monad_secp::PubKey,
    ) {
        let remote_addr = session.remote_addr;
        self.responding_sessions.insert(session_index, session);
        self.prioritized_responders += usize::from(self.is_prioritized(&remote_key));
        self.metrics
            .gauge(self.metric_names.state_responding_sessions)
            .set(self.responding_sessions.len() as u64);
        self.accepted_sessions_by_peer
            .insert((remote_key, session_index));
        self.metrics
            .gauge(self.metric_names.state_accepted_sessions_by_peer_size)
            .set(self.accepted_sessions_by_peer.len() as u64);
        *self.ip_session_counts.entry(remote_addr.ip()).or_insert(0) += 1;
        self.metrics
            .gauge(self.metric_names.state_ip_session_counts_size)
            .set(self.ip_session_counts.len() as u64);
        self.total_sessions += 1;
        self.metrics
            .gauge(self.metric_names.state_total_sessions)
            .set(self.total_sessions as u64);
    }

    pub fn lookup_cookie(&mut self, remote_key: &monad_secp::PubKey) -> Option<[u8; 16]> {
        self.cookies_by_public_key.get(remote_key).copied()
    }

    pub fn store_cookie(&mut self, remote_key: monad_secp::PubKey, cookie: [u8; 16]) {
        self.cookies_by_public_key.put(remote_key, cookie);
    }

    // TODO(dshulyak): Avoid scanning pending responders on every initiation by caching
    // the maximum timestamp per peer key or bounding pending responders per key.
    pub fn get_max_timestamp(&self, remote_key: &monad_secp::PubKey) -> Option<Tai64N> {
        let accepted_max = self
            .accepted_sessions_by_peer
            .range((*remote_key, SessionIndex::new(0))..=(*remote_key, SessionIndex::new(u32::MAX)))
            .filter_map(|(_, session_id)| self.responding_sessions.get(session_id))
            .filter_map(|s| s.initiator_timestamp())
            .max();

        let open_max = self
            .last_established_session_by_public_key
            .get(remote_key)
            .and_then(|sessions| sessions.responder.current)
            .map(|(session_id, _)| session_id)
            .and_then(|session_id| self.transport_sessions.get(&session_id))
            .and_then(|s| s.initiator_timestamp());

        match (accepted_max, open_max) {
            (Some(a), Some(o)) => Some(a.max(o)),
            (Some(a), None) => Some(a),
            (None, Some(o)) => Some(o),
            (None, None) => None,
        }
    }

    pub fn terminate_by_public_key(&mut self, public_key: &monad_secp::PubKey) -> Vec<SocketAddr> {
        let mut session_ids = HashSet::new();

        if let Some(&session_id) = self.initiated_session_by_peer.get(public_key) {
            session_ids.insert(session_id);
        }

        for (key, session_id) in self
            .accepted_sessions_by_peer
            .range((*public_key, SessionIndex::new(0))..=(*public_key, SessionIndex::new(u32::MAX)))
        {
            if key == public_key {
                session_ids.insert(*session_id);
            }
        }

        if let Some(sessions) = self.last_established_session_by_public_key.get(public_key) {
            for (session_id, _) in sessions.initiator.iter() {
                session_ids.insert(session_id);
            }
            for (session_id, _) in sessions.responder.iter() {
                session_ids.insert(session_id);
            }
        }

        let mut terminated_addrs = Vec::new();

        for session_id in session_ids {
            let remote_addr = self
                .transport_sessions
                .get(&session_id)
                .map(|t| t.remote_addr)
                .or_else(|| {
                    self.initiating_sessions
                        .get(&session_id)
                        .map(|i| i.remote_addr)
                })
                .or_else(|| {
                    self.responding_sessions
                        .get(&session_id)
                        .map(|r| r.remote_addr)
                });

            if let Some(addr) = remote_addr {
                self.terminate_session(session_id, public_key, addr);
                terminated_addrs.push(addr);
            }
        }

        terminated_addrs
    }

    #[cfg(test)]
    pub fn total_sessions(&self) -> usize {
        self.total_sessions
    }

    pub(crate) fn pending_initiated_sessions_count(&self) -> usize {
        self.initiating_sessions.len()
    }

    pub(crate) fn set_prioritized_keys(&mut self, keys: HashSet<monad_secp::PubKey>) {
        if self.prioritized_keys == keys {
            return;
        }
        self.prioritized_transports = self
            .transport_sessions
            .values()
            .filter(|session| keys.contains(&session.remote_public_key))
            .count();
        self.prioritized_responders = self
            .responding_sessions
            .values()
            .filter(|session| keys.contains(&session.remote_public_key))
            .count();
        self.prioritized_keys = keys;
    }

    pub(crate) fn is_prioritized(&self, key: &monad_secp::PubKey) -> bool {
        self.prioritized_keys.contains(key)
    }

    pub(crate) fn has_prioritized_keys(&self) -> bool {
        !self.prioritized_keys.is_empty()
    }

    pub(crate) fn ordinary_transport_full(&self, limit: usize) -> bool {
        // Two roles, each with a current and previous transport per validator.
        let reserved = self.prioritized_keys.len().saturating_mul(4);
        self.transport_sessions.len() >= limit
            || self.transport_sessions.len() - self.prioritized_transports
                >= limit.saturating_sub(reserved)
    }

    pub(crate) fn pending_accepted_full(&self, limit: usize, prioritized: bool) -> bool {
        self.responding_sessions.len() >= limit
            || (!prioritized
                && self.responding_sessions.len() - self.prioritized_responders
                    >= limit.saturating_sub(self.prioritized_keys.len()))
    }

    fn can_establish_peer(&self, ip: &IpAddr, public_key: &monad_secp::PubKey) -> bool {
        // Existing peers may rekey at capacity because:
        // 1. Each public key has two roles: initiator and responder.
        // 2. Each role retains only current and previous sessions.
        // 3. On a third session, RoleSessions::push returns the oldest for
        //    insert_transport to terminate, bounding each key to four sessions.
        match self.established_peers_by_ip.get(ip) {
            Some(peers) => {
                peers.contains_key(public_key) || peers.len() < self.max_established_peers_per_ip
            }
            None => self.max_established_peers_per_ip > 0,
        }
    }

    #[cfg(test)]
    pub fn ip_session_count(&self, ip: &IpAddr) -> usize {
        self.ip_session_counts.get(ip).copied().unwrap_or(0)
    }
}

#[cfg(test)]
impl State {
    pub fn new(metric_names: &'static MetricNames, cookie_cache_capacity: usize) -> Self {
        Self::new_with_metadata(metric_names, cookie_cache_capacity)
    }
}

#[cfg(test)]
pub(crate) fn insert_test_responder_session(
    state: &mut State,
    remote_addr: SocketAddr,
) -> SessionIndex {
    use secp256k1::rand::rng;

    use crate::config::Config;
    let mut rng = rng();
    let remote_keypair = monad_secp::KeyPair::generate(&mut rng);
    let remote_public_key = remote_keypair.pubkey();
    let local_keypair = monad_secp::KeyPair::generate(&mut rng);
    let config = Config::default();
    let reservation = state.reserve_session_index().unwrap();
    let local_index = reservation.index();
    let (_, (_, mut initiation)) = InitiatorState::<()>::new(
        &mut rng,
        std::time::SystemTime::now(),
        Duration::ZERO,
        &config,
        SessionIndex::new(1),
        &remote_keypair,
        local_keypair.pubkey(),
        remote_addr,
        None,
        0,
    );
    let validated = ResponderState::validate_init(&local_keypair, &mut initiation).unwrap();
    let (responder, _, _) = ResponderState::new(
        &mut rng,
        Duration::ZERO,
        &config,
        local_index,
        None,
        validated,
        remote_addr,
    );
    reservation.commit();
    state.insert_responder(local_index, responder, remote_public_key);
    local_index
}

#[cfg(test)]
pub(crate) fn insert_test_transport_session(
    state: &mut State,
    remote_addr: SocketAddr,
) -> SessionIndex {
    use secp256k1::rand::rng;

    use crate::{
        protocol::common::{CipherKey, HashOutput},
        session::{SessionState, TransportState},
    };

    let mut rng = rng();
    let keypair = monad_secp::KeyPair::generate(&mut rng);
    let remote_public_key = keypair.pubkey();
    let reservation = state.reserve_session_index().unwrap();
    let local_index = reservation.index();
    let hash1 = HashOutput([0u8; 32]);
    let hash2 = HashOutput([1u8; 32]);
    let common = SessionState::new(
        remote_addr,
        remote_public_key,
        local_index,
        Duration::ZERO,
        0,
        None,
        true,
    );
    let transport = TransportState::new(
        local_index,
        CipherKey::from(&hash1),
        CipherKey::from(&hash2),
        common,
    );
    reservation.commit();
    state.insert_transport(local_index, transport).unwrap();
    local_index
}

#[cfg(test)]
mod tests {
    use std::{
        net::{IpAddr, Ipv4Addr},
        time::SystemTime,
    };

    use secp256k1::rand::rng;

    use super::*;
    use crate::{config::Config, metrics::DEFAULT_METRICS};

    fn create_dummy_hash_output() -> crate::protocol::common::HashOutput {
        crate::protocol::common::HashOutput([0u8; 32])
    }

    fn create_test_transport(
        session_index: SessionIndex,
        remote_public_key: &monad_secp::PubKey,
        remote_addr: SocketAddr,
        is_initiator: bool,
    ) -> TransportState {
        let hash1 = create_dummy_hash_output();
        let hash2 = create_dummy_hash_output();
        let send_key = crate::protocol::common::CipherKey::from(&hash1);
        let recv_key = crate::protocol::common::CipherKey::from(&hash2);
        let common = crate::session::SessionState::new(
            remote_addr,
            *remote_public_key,
            session_index,
            Duration::ZERO,
            0,
            None,
            is_initiator,
        );
        TransportState::new(session_index, send_key, recv_key, common)
    }

    fn create_test_initiator(remote_public_key: &monad_secp::PubKey) -> InitiatorState {
        create_test_initiator_with_addr(
            remote_public_key,
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820),
        )
    }

    fn create_test_initiator_with_addr(
        remote_public_key: &monad_secp::PubKey,
        remote_addr: SocketAddr,
    ) -> InitiatorState {
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let config = Config::default();
        let local_index = SessionIndex::new(1);
        let (initiator, _) = InitiatorState::new(
            &mut rng,
            SystemTime::now(),
            Duration::ZERO,
            &config,
            local_index,
            &keypair,
            *remote_public_key,
            remote_addr,
            None,
            0,
        );
        initiator
    }

    fn create_test_responder(
        remote_public_key: &monad_secp::PubKey,
        _cookie: Option<[u8; 16]>,
    ) -> ResponderState {
        let mut rng = rng();
        let _local_keypair = monad_secp::KeyPair::generate(&mut rng);

        let remote_index = SessionIndex::new(42);
        let sender_index = SessionIndex::new(1);

        let hash1 = create_dummy_hash_output();
        let hash2 = create_dummy_hash_output();

        let ephemeral_keypair = monad_secp::KeyPair::generate(&mut rng);
        let ephemeral_public = ephemeral_keypair.pubkey();

        let handshake_state = crate::protocol::handshake::HandshakeState {
            hash: hash1.into(),
            chaining_key: hash2.into(),
            remote_static: Some(*remote_public_key),
            receiver_index: remote_index.as_u32(),
            sender_index: sender_index.as_u32(),
            ephemeral_private: Some(ephemeral_keypair),
            remote_ephemeral: Some(ephemeral_public),
        };

        let validated_init = crate::session::responder::ValidatedHandshakeInit {
            handshake_state,
            remote_public_key: *remote_public_key,
            timestamp: SystemTime::now().into(),
        };

        let config = Config::default();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)), 51820);
        let local_index = SessionIndex::new(2);

        ResponderState::new(
            &mut rng,
            Duration::ZERO,
            &config,
            local_index,
            None,
            validated_init,
            remote_addr,
        )
        .0
    }

    #[test]
    fn test_allocate_session_index() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        let reservation0 = state.reserve_session_index().unwrap();
        let idx0 = reservation0.index();
        reservation0.commit();

        let reservation1 = state.reserve_session_index().unwrap();
        let idx1 = reservation1.index();
        reservation1.commit();

        let reservation2 = state.reserve_session_index().unwrap();
        let idx2 = reservation2.index();
        reservation2.commit();

        assert_eq!(idx0, SessionIndex::new(0));
        assert_eq!(idx1, SessionIndex::new(1));
        assert_eq!(idx2, SessionIndex::new(2));
        assert!(state.allocated_indices.contains(&idx0));
        assert!(state.allocated_indices.contains(&idx1));
        assert!(state.allocated_indices.contains(&idx2));
    }

    #[test]
    fn test_allocate_session_index_skips_allocated() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        let reservation0 = state.reserve_session_index().unwrap();
        let idx0 = reservation0.index();
        reservation0.commit();

        state.allocated_indices.remove(&idx0);
        state.next_session_index = SessionIndex::new(0);

        let reservation1 = state.reserve_session_index().unwrap();
        let idx1 = reservation1.index();
        reservation1.commit();

        assert_eq!(idx1, SessionIndex::new(0));
    }

    #[test]
    fn test_get_transport_mut() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport_mut(&session_id).is_some());
        assert!(state.get_transport_mut(&SessionIndex::new(999)).is_none());
    }

    #[test]
    fn test_get_transport() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport(&session_id).is_some());
        assert!(state.get_transport(&SessionIndex::new(999)).is_none());
    }

    #[test]
    fn test_get_transport_by_public_key_empty() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        assert!(state.get_transport_by_public_key(&public_key).is_none());
    }

    #[test]
    fn test_get_transport_by_public_key_single_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(1);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport_by_public_key(&public_key).is_some());
    }

    #[test]
    fn test_get_transport_by_public_key_single_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(2);

        let transport = create_test_transport(session_id, &public_key, remote_addr, false);
        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport_by_public_key(&public_key).is_some());
    }

    #[test]
    fn test_get_transport_by_public_key_both_newer_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id_init = SessionIndex::new(1);
        let session_id_resp = SessionIndex::new(2);

        let mut transport_resp =
            create_test_transport(session_id_resp, &public_key, remote_addr, false);
        transport_resp.created = Duration::from_secs(100);
        state
            .insert_transport(session_id_resp, transport_resp)
            .unwrap();

        let mut transport_init =
            create_test_transport(session_id_init, &public_key, remote_addr, true);
        transport_init.created = Duration::from_secs(200);
        state
            .insert_transport(session_id_init, transport_init)
            .unwrap();

        let retrieved = state.get_transport_by_public_key(&public_key).unwrap();
        assert_eq!(retrieved.local_index, session_id_init);
    }

    #[test]
    fn test_get_transport_by_public_key_both_newer_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id_init = SessionIndex::new(1);
        let session_id_resp = SessionIndex::new(2);

        let mut transport_init =
            create_test_transport(session_id_init, &public_key, remote_addr, true);
        transport_init.created = Duration::from_secs(100);
        state
            .insert_transport(session_id_init, transport_init)
            .unwrap();

        let mut transport_resp =
            create_test_transport(session_id_resp, &public_key, remote_addr, false);
        transport_resp.created = Duration::from_secs(200);
        state
            .insert_transport(session_id_resp, transport_resp)
            .unwrap();

        let retrieved = state.get_transport_by_public_key(&public_key).unwrap();
        assert_eq!(retrieved.local_index, session_id_resp);
    }

    #[test]
    fn test_get_transport_by_socket_empty() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        assert!(state.get_transport_by_socket(&addr).is_none());
    }

    #[test]
    fn test_get_transport_by_socket_single() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(5);

        let transport = create_test_transport(session_id, &public_key, addr, true);
        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport_by_socket(&addr).is_some());
    }

    #[test]
    fn test_get_transport_by_socket_both_newer_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id_init = SessionIndex::new(3);
        let session_id_resp = SessionIndex::new(4);

        let mut transport_resp = create_test_transport(session_id_resp, &public_key, addr, false);
        transport_resp.created = Duration::from_secs(100);
        state
            .insert_transport(session_id_resp, transport_resp)
            .unwrap();

        let mut transport_init = create_test_transport(session_id_init, &public_key, addr, true);
        transport_init.created = Duration::from_secs(300);
        state
            .insert_transport(session_id_init, transport_init)
            .unwrap();

        let retrieved = state.get_transport_by_socket(&addr).unwrap();
        assert_eq!(retrieved.local_index, session_id_init);
    }

    #[test]
    fn test_insert_and_get_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(10);
        let initiator = create_test_initiator(&public_key);
        let remote_ip = initiator.remote_addr.ip();

        assert_eq!(state.total_sessions(), 0);
        assert_eq!(state.ip_session_count(&remote_ip), 0);

        state.insert_initiator(session_id, initiator, key_bytes);

        assert!(state.get_initiator(&session_id).is_some());
        assert!(state.initiated_session_by_peer.contains_key(&key_bytes));
        assert_eq!(state.initiated_session_by_peer[&key_bytes], session_id);
        assert_eq!(state.total_sessions(), 1);
        assert_eq!(state.ip_session_count(&remote_ip), 1);
    }

    #[test]
    fn test_insert_and_get_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(20);
        let responder = create_test_responder(&public_key, None);
        let remote_ip = responder.remote_addr.ip();

        assert_eq!(state.total_sessions(), 0);
        assert_eq!(state.ip_session_count(&remote_ip), 0);

        state.insert_responder(session_id, responder, key_bytes);

        assert!(state.get_responder(&session_id).is_some());
        assert!(state
            .accepted_sessions_by_peer
            .contains(&(key_bytes, session_id)));
        assert_eq!(state.total_sessions(), 1);
        assert_eq!(state.ip_session_count(&remote_ip), 1);
    }

    #[test]
    fn test_get_initiator_mut() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(10);
        let initiator = create_test_initiator(&public_key);

        state.insert_initiator(session_id, initiator, key_bytes);
        assert!(state.get_initiator_mut(&session_id).is_some());
    }

    #[test]
    fn test_get_responder_mut() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(20);
        let responder = create_test_responder(&public_key, None);

        state.insert_responder(session_id, responder, key_bytes);
        assert!(state.get_responder_mut(&session_id).is_some());
    }

    #[test]
    fn test_remove_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(10);
        let initiator = create_test_initiator(&public_key);

        state.insert_initiator(session_id, initiator, key_bytes);
        assert!(state.remove_initiator(&session_id).is_some());
        assert!(state.get_initiator(&session_id).is_none());
    }

    #[test]
    fn test_remove_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(20);
        let responder = create_test_responder(&public_key, None);

        state.insert_responder(session_id, responder, key_bytes);
        assert!(state.remove_responder(&session_id).is_some());
        assert!(state.get_responder(&session_id).is_none());
    }

    #[test]
    fn test_insert_transport_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);

        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport(&session_id).is_some());
        let key_bytes = public_key;
        assert!(state
            .last_established_session_by_public_key
            .contains_key(&key_bytes));
        assert!(state
            .last_established_session_by_socket
            .contains_key(&remote_addr));
    }

    #[test]
    fn test_insert_transport_keeps_previous_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let remote_ip = remote_addr.ip();

        let first_session_id = SessionIndex::new(100);
        let transport1 = create_test_transport(first_session_id, &public_key, remote_addr, true);
        state
            .insert_transport(first_session_id, transport1)
            .unwrap();

        assert_eq!(state.total_sessions(), 0);

        let second_session_id = SessionIndex::new(101);
        let transport2 = create_test_transport(second_session_id, &public_key, remote_addr, true);
        state
            .insert_transport(second_session_id, transport2)
            .unwrap();

        assert!(state.get_transport(&first_session_id).is_some());
        assert!(state.get_transport(&second_session_id).is_some());
        assert_eq!(state.total_sessions(), 0);
        assert_eq!(state.ip_session_count(&remote_ip), 0);

        let third_session_id = SessionIndex::new(102);
        let transport3 = create_test_transport(third_session_id, &public_key, remote_addr, true);
        state
            .insert_transport(third_session_id, transport3)
            .unwrap();

        assert!(state.get_transport(&first_session_id).is_none());
        assert!(state.get_transport(&second_session_id).is_some());
        assert!(state.get_transport(&third_session_id).is_some());
    }

    #[test]
    fn test_insert_transport_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(200);

        let transport = create_test_transport(session_id, &public_key, remote_addr, false);

        state.insert_transport(session_id, transport).unwrap();

        assert!(state.get_transport(&session_id).is_some());
    }

    #[test]
    fn test_insert_transport_both_initiator_and_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);

        let init_session_id = SessionIndex::new(100);
        let transport_init = create_test_transport(init_session_id, &public_key, remote_addr, true);
        state
            .insert_transport(init_session_id, transport_init)
            .unwrap();

        let resp_session_id = SessionIndex::new(200);
        let transport_resp =
            create_test_transport(resp_session_id, &public_key, remote_addr, false);
        state
            .insert_transport(resp_session_id, transport_resp)
            .unwrap();

        assert!(state.get_transport(&init_session_id).is_some());
        assert!(state.get_transport(&resp_session_id).is_some());

        let key_bytes = public_key;
        let sessions = state
            .last_established_session_by_public_key
            .get(&key_bytes)
            .unwrap();
        assert!(!sessions.initiator.is_empty());
        assert!(!sessions.responder.is_empty());
    }

    #[test]
    fn test_handle_terminate_removes_transport() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        let reservation = state.reserve_session_index().unwrap();
        reservation.commit();

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(state.get_transport(&session_id).is_none());
        assert!(!state.allocated_indices.contains(&session_id));
    }

    #[test]
    fn test_handle_terminate_cleans_up_by_public_key() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(!state
            .last_established_session_by_public_key
            .contains_key(&key_bytes));
    }

    #[test]
    fn test_handle_terminate_preserves_other_slot() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);

        let init_session_id = SessionIndex::new(100);
        let transport_init = create_test_transport(init_session_id, &public_key, remote_addr, true);
        state
            .insert_transport(init_session_id, transport_init)
            .unwrap();

        let resp_session_id = SessionIndex::new(200);
        let transport_resp =
            create_test_transport(resp_session_id, &public_key, remote_addr, false);
        state
            .insert_transport(resp_session_id, transport_resp)
            .unwrap();

        state.terminate_session(init_session_id, &key_bytes, remote_addr);

        assert!(state
            .last_established_session_by_public_key
            .contains_key(&key_bytes));
        let sessions = state
            .last_established_session_by_public_key
            .get(&key_bytes)
            .unwrap();
        assert!(sessions.initiator.is_empty());
        assert!(!sessions.responder.is_empty());
    }

    #[test]
    fn test_handle_terminate_cleans_up_by_socket() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let transport = create_test_transport(session_id, &public_key, remote_addr, true);
        state.insert_transport(session_id, transport).unwrap();

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(!state
            .last_established_session_by_socket
            .contains_key(&remote_addr));
    }

    #[test]
    fn test_handle_terminate_removes_initiator() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);
        let remote_ip = remote_addr.ip();

        let initiator = create_test_initiator(&public_key);
        state.insert_initiator(session_id, initiator, key_bytes);

        assert_eq!(state.total_sessions(), 1);
        assert_eq!(state.ip_session_count(&remote_ip), 1);

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(state.get_initiator(&session_id).is_none());
        assert_eq!(state.total_sessions(), 0);
        assert_eq!(state.ip_session_count(&remote_ip), 0);
    }

    #[test]
    fn test_handle_terminate_removes_responder() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let session_id = SessionIndex::new(200);

        let responder = create_test_responder(&public_key, None);
        let remote_addr = responder.remote_addr;
        let remote_ip = remote_addr.ip();
        state.insert_responder(session_id, responder, key_bytes);

        assert_eq!(state.total_sessions(), 1);
        assert_eq!(state.ip_session_count(&remote_ip), 1);

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(state.get_responder(&session_id).is_none());
        assert!(!state
            .accepted_sessions_by_peer
            .contains(&(key_bytes, session_id)));
        assert_eq!(state.total_sessions(), 0);
        assert_eq!(state.ip_session_count(&remote_ip), 0);
    }

    #[test]
    fn test_handle_terminate_removes_initiated_session_by_peer() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let remote_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), 51820);
        let session_id = SessionIndex::new(100);

        let initiator = create_test_initiator(&public_key);
        state.insert_initiator(session_id, initiator, key_bytes);

        state.terminate_session(session_id, &key_bytes, remote_addr);

        assert!(!state.initiated_session_by_peer.contains_key(&key_bytes));
    }

    #[test]
    fn test_lookup_cookie_cache_none() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        assert!(state.lookup_cookie(&key_bytes).is_none());
    }

    #[test]
    fn test_store_and_lookup_cookie_cache() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        let cookie = [7u8; 16];

        state.store_cookie(key_bytes, cookie);

        assert_eq!(state.lookup_cookie(&key_bytes), Some(cookie));
    }

    #[test]
    fn test_get_max_timestamp_empty() {
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let mut rng = rng();
        let keypair = monad_secp::KeyPair::generate(&mut rng);
        let public_key = keypair.pubkey();
        let key_bytes = public_key;
        assert!(state.get_max_timestamp(&key_bytes).is_none());
    }

    #[test]
    fn test_reserve_success_and_commit() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        let index = {
            let reservation = state.reserve_session_index().unwrap();
            reservation.index()
        };
        assert_eq!(index, SessionIndex::new(0));
        assert_eq!(state.next_session_index, SessionIndex::new(0));

        let reservation = state.reserve_session_index().unwrap();
        assert_eq!(reservation.index(), SessionIndex::new(0));
        reservation.commit();
        assert_eq!(state.next_session_index, SessionIndex::new(1));
        assert!(state.allocated_indices.contains(&SessionIndex::new(0)));

        let reservation2 = state.reserve_session_index().unwrap();
        let index2 = reservation2.index();
        assert_eq!(index2, SessionIndex::new(1));
        reservation2.commit();
        assert_eq!(state.next_session_index, SessionIndex::new(2));
        assert!(state.allocated_indices.contains(&SessionIndex::new(1)));
    }

    #[test]
    fn test_reserve_drop_without_commit() {
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        {
            let _reservation = state.reserve_session_index().unwrap();
            assert_eq!(state.next_session_index, SessionIndex::new(0));
        }

        assert_eq!(state.next_session_index, SessionIndex::new(0));

        let reservation2 = state.reserve_session_index().unwrap();
        let index2 = reservation2.index();
        assert_eq!(index2, SessionIndex::new(0));
        reservation2.commit();
        assert_eq!(state.next_session_index, SessionIndex::new(1));
        assert!(state.allocated_indices.contains(&SessionIndex::new(0)));
    }
}
