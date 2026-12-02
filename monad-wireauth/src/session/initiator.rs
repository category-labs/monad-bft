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
    collections::{vec_deque, VecDeque},
    iter,
    net::SocketAddr,
    ops::{Deref, DerefMut},
    time::{Duration, SystemTime},
};

use bytes::Bytes;

use super::{
    common::{add_jitter, SessionError, SessionState, SessionTimeoutResult},
    transport::TransportState,
};
use crate::{
    config::Config,
    protocol::{
        common::*,
        handshake::{self},
        messages::{CookieReply, HandshakeInitiation, HandshakeResponse},
    },
};

pub struct ValidatedHandshakeResponse {
    transport_keys: crate::protocol::common::TransportKeys,
    remote_index: SessionIndex,
}

pub fn validate_handshake_response(
    local_static_key: &monad_secp::KeyPair,
    psk: &[u8; 32],
    handshake_state: &handshake::HandshakeState,
    msg: &mut HandshakeResponse,
) -> Result<ValidatedHandshakeResponse, SessionError> {
    let initiator_ephemeral_private = handshake_state
        .ephemeral_private
        .as_ref()
        .expect("ephemeral private key must be set");
    let transport_keys = handshake::accept_handshake_response(
        local_static_key,
        initiator_ephemeral_private,
        &handshake_state.hash,
        &handshake_state.chaining_key,
        msg,
        psk,
    )
    .map_err(SessionError::HandshakeError)?;

    Ok(ValidatedHandshakeResponse {
        transport_keys,
        remote_index: msg.sender_index.into(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseAdmission {
    Unfiltered,
    Filtered,
}

enum ResponseState {
    Unfiltered(Box<handshake::HandshakeState>),
    Validating,
    Filtered(Box<handshake::HandshakeState>),
}

pub struct InitiatorState<M = ()> {
    common: SessionState,
    response_state: ResponseState,
    buffered_messages: VecDeque<(Bytes, M)>,
    buffered_bytes: usize,
}

impl<M> InitiatorState<M> {
    #[allow(clippy::too_many_arguments)]
    pub fn new<R: secp256k1::rand::Rng + secp256k1::rand::CryptoRng>(
        rng: &mut R,
        system_time: SystemTime,
        duration_since_start: Duration,
        config: &Config,
        local_session_index: SessionIndex,
        local_static_key: &monad_secp::KeyPair,
        remote_static_key: monad_secp::PubKey,
        remote_addr: SocketAddr,
        cookie_secret: Option<[u8; 16]>,
        retry_attempts: u64,
    ) -> (Self, (Duration, HandshakeInitiation)) {
        let (init_msg, handshake_state) = handshake::send_handshake_init(
            rng,
            system_time,
            local_session_index.as_u32(),
            local_static_key,
            &remote_static_key,
            cookie_secret.as_ref(),
        );

        let mac1 = init_msg.mac1.0;
        let mut common = SessionState::new(
            remote_addr,
            remote_static_key,
            local_session_index,
            duration_since_start,
            retry_attempts,
            None,
            true,
        );
        common.last_handshake_mac1 = Some(mac1);

        let mut session = InitiatorState {
            common,
            response_state: ResponseState::Unfiltered(Box::new(handshake_state)),
            buffered_messages: VecDeque::new(),
            buffered_bytes: 0,
        };

        let timeout_with_jitter = add_jitter(
            rng,
            config.initiation_timeout,
            config.session_timeout_jitter,
        );
        session
            .common
            .reset_session_timeout(duration_since_start, timeout_with_jitter);

        let timer = session
            .common
            .get_next_deadline()
            .expect("expected at least one timer to be set");

        (session, (timer, init_msg))
    }

    pub fn response_admission(&self) -> Option<ResponseAdmission> {
        match self.response_state {
            ResponseState::Unfiltered(_) => Some(ResponseAdmission::Unfiltered),
            ResponseState::Validating => None,
            ResponseState::Filtered(_) => Some(ResponseAdmission::Filtered),
        }
    }

    pub fn take_handshake_state(&mut self) -> Option<Box<handshake::HandshakeState>> {
        match std::mem::replace(&mut self.response_state, ResponseState::Validating) {
            ResponseState::Unfiltered(state) | ResponseState::Filtered(state) => Some(state),
            ResponseState::Validating => None,
        }
    }

    pub fn restore_handshake_state(
        &mut self,
        state: Box<handshake::HandshakeState>,
        admission: ResponseAdmission,
    ) {
        self.response_state = match admission {
            ResponseAdmission::Unfiltered => ResponseState::Unfiltered(state),
            ResponseAdmission::Filtered => ResponseState::Filtered(state),
        };
    }

    pub fn establish<R: secp256k1::rand::Rng>(
        mut self,
        rng: &mut R,
        config: &Config,
        duration_since_start: Duration,
        validated_response: ValidatedHandshakeResponse,
    ) -> (TransportState, MessagesToSend<M>) {
        self.common.reset_session_timeout(
            duration_since_start,
            add_jitter(rng, config.session_timeout, config.session_timeout_jitter),
        );
        self.common.reset_rekey(
            duration_since_start,
            add_jitter(rng, config.rekey_interval, config.rekey_jitter),
        );
        self.common
            .set_max_session_duration(duration_since_start, config.max_session_duration);
        self.common
            .reset_gc_deadline(duration_since_start, config.gc_idle_timeout);

        let transport = TransportState::new(
            validated_response.remote_index,
            validated_response.transport_keys.send_key,
            validated_response.transport_keys.recv_key,
            self.common,
        );
        let messages = MessagesToSend::new(self.buffered_messages);
        (transport, messages)
    }

    pub fn handle_cookie(
        &mut self,
        cookie_reply: &mut CookieReply,
    ) -> Result<Option<[u8; 16]>, SessionError> {
        self.common.handle_cookie(cookie_reply)
    }

    pub fn tick(
        &mut self,
        duration_since_start: Duration,
    ) -> Option<(Option<Duration>, SessionTimeoutResult)> {
        let session_timeout_expired = self
            .common
            .session_timeout_deadline
            .is_some_and(|deadline| deadline <= duration_since_start);

        if !session_timeout_expired {
            return None;
        }

        self.common.clear_session_timeout();
        let (terminated, rekey) = self.handle_session_timeout();
        let timer = self.common.get_next_deadline();
        Some((timer, SessionTimeoutResult { terminated, rekey }))
    }

    pub fn buffer_message(&mut self, message: Bytes, metadata: M) {
        self.buffered_bytes = self.buffered_bytes.saturating_add(message.len());
        self.buffered_messages.push_back((message, metadata));
    }

    pub fn buffered_message_count(&self) -> usize {
        self.buffered_messages.len()
    }

    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }
}

pub struct MessagesToSend<M> {
    inner: MessagesToSendInner<M>,
}

enum MessagesToSendInner<M> {
    Buffered(vec_deque::IntoIter<(Bytes, M)>),
    Keepalive(iter::Once<Bytes>),
}

impl<M> MessagesToSend<M> {
    fn new(messages: VecDeque<(Bytes, M)>) -> Self {
        let inner = if messages.is_empty() {
            MessagesToSendInner::Keepalive(iter::once(Bytes::new()))
        } else {
            MessagesToSendInner::Buffered(messages.into_iter())
        };
        Self { inner }
    }

    pub fn is_buffered(&self) -> bool {
        matches!(self.inner, MessagesToSendInner::Buffered(_))
    }
}

impl<M> Iterator for MessagesToSend<M> {
    type Item = (Bytes, Option<M>);

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            MessagesToSendInner::Buffered(iter) => iter
                .next()
                .map(|(message, metadata)| (message, Some(metadata))),
            MessagesToSendInner::Keepalive(iter) => iter.next().map(|message| (message, None)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            MessagesToSendInner::Buffered(iter) => iter.size_hint(),
            MessagesToSendInner::Keepalive(iter) => iter.size_hint(),
        }
    }
}

impl<M> ExactSizeIterator for MessagesToSend<M> {
    fn len(&self) -> usize {
        match &self.inner {
            MessagesToSendInner::Buffered(iter) => iter.len(),
            MessagesToSendInner::Keepalive(iter) => iter.len(),
        }
    }
}

impl<M> Deref for InitiatorState<M> {
    type Target = SessionState;

    fn deref(&self) -> &Self::Target {
        &self.common
    }
}

impl<M> DerefMut for InitiatorState<M> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.common
    }
}
