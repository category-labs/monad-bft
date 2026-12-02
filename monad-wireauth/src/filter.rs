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
    net::{IpAddr, SocketAddr},
    num::NonZeroUsize,
    time::Duration,
};

use lru::LruCache;
use monad_executor::ExecutorMetrics;
use tracing::{debug, trace};

use crate::{
    metrics::{init_filter_executor_metrics, MetricNames},
    state::State,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterAction {
    Pass,
    SendCookie,
    Drop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandshakeKind {
    Initiation,
    Response,
}

/// Decides whether a MAC1-valid handshake packet is validated, challenged with a cookie, or
/// dropped. Without a valid cookie a packet is validated unless the handshake worker is
/// under load, in which case it gets a cookie reply. With a valid cookie it is validated at
/// most once per `ip_rate_limit_window` for each source IP.
// NOTE that rate limiting for ipv6 is not properly supported
pub struct Filter {
    ip_request_history: LruCache<IpAddr, Duration>,
    ip_rate_limit_window: Duration,
    total_transport_sessions: usize,
    max_pending_accepted_sessions: usize,
    metrics: ExecutorMetrics,
    metric_names: &'static MetricNames,
}

impl Filter {
    pub fn new(
        metric_names: &'static MetricNames,
        ip_rate_limit_window: Duration,
        ip_history_capacity: usize,
        total_transport_sessions: usize,
        max_pending_accepted_sessions: usize,
    ) -> Self {
        Self {
            ip_request_history: LruCache::new(NonZeroUsize::new(ip_history_capacity).unwrap()),
            ip_rate_limit_window,
            total_transport_sessions,
            max_pending_accepted_sessions,
            metrics: init_filter_executor_metrics(metric_names),
            metric_names,
        }
    }

    pub fn metrics(&self) -> &ExecutorMetrics {
        &self.metrics
    }

    pub fn apply<M>(
        &mut self,
        state: &State<M>,
        handshake_kind: HandshakeKind,
        remote_addr: SocketAddr,
        duration_since_start: Duration,
        cookie_valid: bool,
        under_load: bool,
    ) -> FilterAction {
        trace!(remote_addr = %remote_addr, cookie_valid, under_load, "applying filter");
        let transport_sessions = state.transport_sessions_count();
        let pending_accepted_sessions = state.pending_accepted_sessions_count();

        let action = self
            .check_total_transport_sessions(transport_sessions, remote_addr)
            .or_else(|| match handshake_kind {
                HandshakeKind::Initiation => self
                    .check_pending_accepted_session_limit(pending_accepted_sessions, remote_addr),
                // Responses promote an existing pending session without allocating a new one.
                HandshakeKind::Response => None,
            })
            .unwrap_or_else(|| {
                if cookie_valid {
                    self.check_verified_request(remote_addr, duration_since_start)
                } else if under_load {
                    debug!(remote_addr = %remote_addr, "under load - sending cookie reply");
                    FilterAction::SendCookie
                } else {
                    FilterAction::Pass
                }
            });

        self.record_metric(action);
        action
    }

    fn check_total_transport_sessions(
        &self,
        transport_sessions: usize,
        remote_addr: SocketAddr,
    ) -> Option<FilterAction> {
        (transport_sessions >= self.total_transport_sessions).then(|| {
            debug!(
                remote_addr = %remote_addr,
                transport_sessions,
                total_transport_sessions = self.total_transport_sessions,
                "too many established transport sessions - rejecting new handshake"
            );
            FilterAction::Drop
        })
    }

    fn check_pending_accepted_session_limit(
        &mut self,
        pending_accepted_sessions: usize,
        remote_addr: SocketAddr,
    ) -> Option<FilterAction> {
        (pending_accepted_sessions >= self.max_pending_accepted_sessions).then(|| {
            self.metrics
                .gauge(self.metric_names.filter_pending_accepted_session_limit)
                .inc();
            debug!(
                remote_addr = %remote_addr,
                pending_accepted_sessions,
                max_pending_accepted_sessions = self.max_pending_accepted_sessions,
                "too many pending accepted sessions - rejecting new handshake"
            );
            FilterAction::Drop
        })
    }

    fn check_verified_request(
        &mut self,
        remote_addr: SocketAddr,
        duration_since_start: Duration,
    ) -> FilterAction {
        if self.check_ip_rate_limit(remote_addr.ip(), duration_since_start) {
            debug!(remote_addr = %remote_addr, "ip rate limit exceeded");
            return FilterAction::Drop;
        }

        self.ip_request_history
            .put(remote_addr.ip(), duration_since_start);
        self.metrics
            .gauge(self.metric_names.filter_ip_request_history_size)
            .set(self.ip_request_history.len() as u64);
        FilterAction::Pass
    }

    // TODO(dshulyak): Consider a per-IP token bucket with a small burst allowance for
    // peers behind a shared NAT or restarting quickly.
    fn check_ip_rate_limit(&mut self, ip: IpAddr, duration_since_start: Duration) -> bool {
        let window_start = duration_since_start.saturating_sub(self.ip_rate_limit_window);
        matches!(
            self.ip_request_history.peek(&ip),
            Some(last_time) if *last_time >= window_start
        )
    }

    fn record_metric(&mut self, action: FilterAction) {
        let metric = match action {
            FilterAction::Pass => self.metric_names.filter_pass,
            FilterAction::SendCookie => self.metric_names.filter_send_cookie,
            FilterAction::Drop => self.metric_names.filter_drop,
        };
        self.metrics.gauge(metric).inc();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::Config,
        metrics::DEFAULT_METRICS,
        state::{insert_test_responder_session, insert_test_transport_session},
    };

    fn filter(total_transport_sessions: usize, max_pending_accepted_sessions: usize) -> Filter {
        Filter::new(
            DEFAULT_METRICS,
            Duration::from_secs(10),
            1_000,
            total_transport_sessions,
            max_pending_accepted_sessions,
        )
    }

    fn state() -> State {
        State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity)
    }

    #[rstest::rstest]
    #[case(false, false, FilterAction::Pass)]
    #[case(false, true, FilterAction::SendCookie)]
    #[case(true, false, FilterAction::Pass)]
    #[case(true, true, FilterAction::Pass)]
    fn test_cookie_required_only_under_load(
        #[case] cookie_valid: bool,
        #[case] under_load: bool,
        #[case] expected: FilterAction,
    ) {
        let mut filter = filter(100, 100);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for kind in [HandshakeKind::Initiation, HandshakeKind::Response] {
            let action = filter.apply(
                &state(),
                kind,
                addr,
                Duration::from_secs(60) * kind as u32,
                cookie_valid,
                under_load,
            );
            assert_eq!(action, expected);
        }
    }

    #[test]
    fn test_unverified_requests_are_not_rate_limited() {
        let mut filter = filter(100, 100);
        let state = state();
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..1_000 {
            assert_eq!(
                filter.apply(
                    &state,
                    HandshakeKind::Initiation,
                    addr,
                    Duration::ZERO,
                    false,
                    false
                ),
                FilterAction::Pass
            );
        }
    }

    #[test]
    fn test_total_transport_sessions_drops() {
        let mut filter = filter(10, 100);
        let mut state = state();
        for i in 0..10 {
            insert_test_transport_session(&mut state, format!("10.0.0.{i}:51820").parse().unwrap());
        }
        let addr = "127.0.0.1:8080".parse().unwrap();
        for (kind, cookie_valid) in [
            (HandshakeKind::Initiation, false),
            (HandshakeKind::Response, true),
        ] {
            assert_eq!(
                filter.apply(&state, kind, addr, Duration::ZERO, cookie_valid, true),
                FilterAction::Drop
            );
        }
    }

    #[test]
    fn test_pending_accepted_session_limit_drops_initiations_only() {
        let mut filter = filter(100, 10);
        let mut state = state();
        for i in 0..10 {
            insert_test_responder_session(&mut state, format!("10.0.0.{i}:51820").parse().unwrap());
        }
        let addr = "127.0.0.1:8080".parse().unwrap();
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false,
                false
            ),
            FilterAction::Drop
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Response,
                addr,
                Duration::ZERO,
                false,
                false
            ),
            FilterAction::Pass
        );
    }

    #[test]
    fn test_ip_rate_limit_only_applies_to_verified_requests() {
        let mut filter = filter(100, 100);
        let state = state();
        let addr = "127.0.0.1:8080".parse().unwrap();
        let other = "127.0.0.2:8080".parse().unwrap();
        let apply = |filter: &mut Filter, addr, seconds, cookie_valid| {
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::from_secs(seconds),
                cookie_valid,
                true,
            )
        };

        assert_eq!(apply(&mut filter, addr, 0, true), FilterAction::Pass);
        assert_eq!(apply(&mut filter, addr, 1, true), FilterAction::Drop);
        assert_eq!(apply(&mut filter, addr, 2, false), FilterAction::SendCookie);
        assert_eq!(apply(&mut filter, other, 3, true), FilterAction::Pass);
        assert_eq!(apply(&mut filter, addr, 10, true), FilterAction::Drop);
        assert_eq!(apply(&mut filter, addr, 11, true), FilterAction::Pass);
    }

    #[test]
    fn test_ip_rate_limit_check_does_not_refresh_lru_recency() {
        let mut filter = Filter::new(DEFAULT_METRICS, Duration::from_secs(30), 2, 100, 100);
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        let addr1: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let addr2: SocketAddr = "127.0.0.2:8080".parse().unwrap();
        let addr3: SocketAddr = "127.0.0.3:8080".parse().unwrap();

        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr1,
                Duration::ZERO,
                true,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr2,
                Duration::from_secs(20),
                true,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr1,
                Duration::from_secs(25),
                true,
                false
            ),
            FilterAction::Drop
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr3,
                Duration::from_secs(40),
                true,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr2,
                Duration::from_secs(41),
                true,
                false
            ),
            FilterAction::Drop
        );
    }
}
