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
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    num::{NonZeroU32, NonZeroUsize},
    time::Duration,
};

use lru::LruCache;
use monad_executor::ExecutorMetrics;
use tracing::{debug, trace, warn};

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

// Filter ...
// NOTE that rate limiting for ipv6 is not properly supported
pub struct Filter {
    cookie_unverified_counter: u64,
    cookie_verified_counter: u64,
    last_reset: Duration,
    handshake_cookie_unverified_rate_limit: u64,
    handshake_cookie_verified_rate_limit: u64,
    handshake_rate_reset_interval: Duration,
    // GCRA theoretical arrival time: the time at which all consumed tokens have refilled.
    ip_request_history: LruCache<IpAddr, Duration>,
    ip_rate_limit_window: Duration,
    ip_burst_tolerance: Duration,
    priority_ip_request_history: HashMap<IpAddr, Duration>,
    priority_ip_rate_limit_window: Duration,
    priority_ip_burst_tolerance: Duration,
    total_transport_sessions: usize,
    max_pending_accepted_sessions: usize,
    metrics: ExecutorMetrics,
    metric_names: &'static MetricNames,
}

impl Filter {
    // This is essentially a "configuration constructor" for `Filter`.
    // Keeping it as a single constructor avoids proliferating ad-hoc config structs
    // across call sites. Clippy's default threshold is 7 args; we intentionally exceed it.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        metric_names: &'static MetricNames,
        handshake_cookie_unverified_rate_limit: u64,
        handshake_cookie_verified_rate_limit: u64,
        handshake_rate_reset_interval: Duration,
        ip_rate_limit_window: Duration,
        ip_rate_limit_burst: NonZeroU32,
        ip_history_capacity: usize,
        total_transport_sessions: usize,
        max_pending_accepted_sessions: usize,
    ) -> Self {
        Self {
            cookie_unverified_counter: 0,
            cookie_verified_counter: 0,
            last_reset: Duration::ZERO,
            handshake_cookie_unverified_rate_limit,
            handshake_cookie_verified_rate_limit,
            handshake_rate_reset_interval,
            ip_request_history: LruCache::new(NonZeroUsize::new(ip_history_capacity).unwrap()),
            ip_rate_limit_window,
            ip_burst_tolerance: ip_rate_limit_window.saturating_mul(ip_rate_limit_burst.get() - 1),
            priority_ip_request_history: HashMap::new(),
            priority_ip_rate_limit_window: Duration::ZERO,
            priority_ip_burst_tolerance: Duration::ZERO,
            total_transport_sessions,
            max_pending_accepted_sessions,
            metrics: init_filter_executor_metrics(metric_names),
            metric_names,
        }
    }

    pub fn metrics(&self) -> &ExecutorMetrics {
        &self.metrics
    }

    pub(crate) fn configure_priority_rate(&mut self, window: Duration, burst: NonZeroU32) {
        self.priority_ip_rate_limit_window = window;
        self.priority_ip_burst_tolerance = window.saturating_mul(burst.get() - 1);
    }

    pub(crate) fn set_prioritized_ips(&mut self, ips: HashSet<IpAddr>) {
        self.priority_ip_request_history
            .retain(|ip, _| ips.contains(ip));
        for ip in ips {
            self.priority_ip_request_history.entry(ip).or_default();
        }
    }

    pub fn tick(&mut self, duration_since_start: Duration) {
        let expected_reset_time = self.last_reset + self.handshake_rate_reset_interval;
        if duration_since_start.saturating_sub(self.last_reset)
            >= self.handshake_rate_reset_interval
        {
            // tick on filter is expected to be atleast as often as the reset interval
            if let Some(elapsed) = duration_since_start.checked_sub(expected_reset_time) {
                let elapsed_ms = elapsed.as_millis();
                if elapsed_ms > 100 {
                    warn!(
                        elapsed_ms=elapsed_ms,
                        last_reset=?self.last_reset,
                        expected_reset_time=?expected_reset_time,
                        "filter reset deadline is too old"
                    );
                }
            }
            self.cookie_unverified_counter = 0;
            self.cookie_verified_counter = 0;
            self.last_reset = duration_since_start;
        }
    }

    pub fn next_reset_time(&self) -> Duration {
        self.last_reset + self.handshake_rate_reset_interval
    }

    pub fn apply<M>(
        &mut self,
        state: &State<M>,
        handshake_kind: HandshakeKind,
        remote_addr: SocketAddr,
        duration_since_start: Duration,
        cookie_valid: bool,
    ) -> FilterAction {
        trace!(remote_addr = %remote_addr, cookie_valid = cookie_valid, "applying filter");
        let ip = remote_addr.ip();
        // A validator can qualify for reserved capacity before discovery confirms its IP.
        // Check the ordinary limits again after authenticating the peer key.
        let has_prioritized_keys = state.has_prioritized_keys();
        let ordinary_full = state.ordinary_transport_full(self.total_transport_sessions);
        let action = if !has_prioritized_keys && ordinary_full {
            debug!(%remote_addr, "transport admission capacity exhausted");
            FilterAction::Drop
        } else if handshake_kind == HandshakeKind::Initiation
            && self.pending_accepted_full(state, has_prioritized_keys, remote_addr)
        {
            FilterAction::Drop
        } else if cookie_valid {
            if let Some(arrival_time) = self.priority_ip_request_history.get_mut(&ip) {
                if let Some(next_arrival) = next_ip_arrival(
                    *arrival_time,
                    duration_since_start,
                    self.priority_ip_rate_limit_window,
                    self.priority_ip_burst_tolerance,
                ) {
                    *arrival_time = next_arrival;
                    self.metrics
                        .gauge(self.metric_names.filter_priority_pass)
                        .inc();
                    self.record_metric(FilterAction::Pass);
                    return FilterAction::Pass;
                }
                self.metrics
                    .gauge(self.metric_names.filter_priority_fallback)
                    .inc();
            }
            self.check_verified_request(remote_addr, duration_since_start)
        } else if ordinary_full
            || (handshake_kind == HandshakeKind::Initiation
                && state.pending_accepted_full(self.max_pending_accepted_sessions, false))
        {
            FilterAction::SendCookie
        } else {
            self.check_unverified_request(remote_addr)
        };

        if action == FilterAction::Pass {
            if cookie_valid {
                self.cookie_verified_counter += 1;
            } else {
                self.cookie_unverified_counter += 1;
            }
        }

        self.record_metric(action);
        action
    }

    pub(crate) fn pending_accepted_full<M>(
        &mut self,
        state: &State<M>,
        prioritized: bool,
        remote_addr: SocketAddr,
    ) -> bool {
        let full = state.pending_accepted_full(self.max_pending_accepted_sessions, prioritized);
        if full {
            self.metrics
                .gauge(self.metric_names.filter_pending_accepted_session_limit)
                .inc();
            debug!(
                remote_addr = %remote_addr,
                max_pending_accepted_sessions = self.max_pending_accepted_sessions,
                "too many pending accepted sessions - rejecting new handshake"
            );
        }
        full
    }

    fn check_unverified_request(&self, remote_addr: SocketAddr) -> FilterAction {
        if self.cookie_unverified_counter >= self.handshake_cookie_unverified_rate_limit {
            debug!(
                remote_addr = %remote_addr,
                unverified_counter = self.cookie_unverified_counter,
                unverified_rate_limit = self.handshake_cookie_unverified_rate_limit,
                "cookie-unverified rate limit exceeded - sending cookie reply"
            );
            FilterAction::SendCookie
        } else {
            FilterAction::Pass
        }
    }

    fn check_verified_request(
        &mut self,
        remote_addr: SocketAddr,
        duration_since_start: Duration,
    ) -> FilterAction {
        if self.cookie_verified_counter >= self.handshake_cookie_verified_rate_limit {
            debug!(
                remote_addr = %remote_addr,
                counter = self.cookie_verified_counter,
                verified_rate_limit = self.handshake_cookie_verified_rate_limit,
                "cookie-verified rate limit exceeded - dropping handshake"
            );
            return FilterAction::Drop;
        }

        if self.check_ip_rate_limit(remote_addr.ip(), duration_since_start) {
            debug!(remote_addr = %remote_addr, "ip rate limit exceeded");
            return FilterAction::Drop;
        }

        self.metrics
            .gauge(self.metric_names.filter_ip_request_history_size)
            .set(self.ip_request_history.len() as u64);
        FilterAction::Pass
    }

    fn check_ip_rate_limit(&mut self, ip: IpAddr, duration_since_start: Duration) -> bool {
        let arrival_time = self
            .ip_request_history
            .peek(&ip)
            .copied()
            .unwrap_or(duration_since_start);
        let Some(next_arrival) = next_ip_arrival(
            arrival_time,
            duration_since_start,
            self.ip_rate_limit_window,
            self.ip_burst_tolerance,
        ) else {
            return true;
        };
        self.ip_request_history.put(ip, next_arrival);
        false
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

fn next_ip_arrival(
    arrival: Duration,
    now: Duration,
    window: Duration,
    burst_tolerance: Duration,
) -> Option<Duration> {
    (now >= arrival.saturating_sub(burst_tolerance))
        .then(|| arrival.max(now).saturating_add(window))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::{
        config::Config,
        metrics::DEFAULT_METRICS,
        state::{insert_test_responder_session, insert_test_transport_session},
    };

    fn default_filter() -> Filter {
        Filter::new(
            DEFAULT_METRICS,
            100,
            100,
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        )
    }

    fn configured_filter(config: &Config) -> Filter {
        Filter::new(
            DEFAULT_METRICS,
            config.handshake_cookie_unverified_rate_limit,
            config.handshake_cookie_verified_rate_limit,
            config.handshake_rate_reset_interval,
            config.ip_rate_limit_window,
            config.ip_rate_limit_burst,
            config.ip_history_capacity,
            config.total_transport_sessions,
            config.max_pending_accepted_sessions,
        )
    }

    #[test]
    fn priority_rate_budget_is_per_ip_and_preserved_on_refresh() {
        let mut filter = default_filter();
        filter.handshake_cookie_verified_rate_limit = 1;
        filter.configure_priority_rate(Duration::from_secs(2), NonZeroU32::MIN);
        let state = State::<()>::new(DEFAULT_METRICS, 100);
        let first: SocketAddr = "192.0.2.1:8001".parse().unwrap();
        let second: SocketAddr = "192.0.2.2:8001".parse().unwrap();
        let ips = HashSet::from([first.ip(), second.ip()]);
        let apply = |filter: &mut Filter, addr| {
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                true,
            )
        };

        filter.set_prioritized_ips(ips.clone());
        assert_eq!(apply(&mut filter, first), FilterAction::Pass);
        assert_eq!(filter.cookie_verified_counter, 0);

        filter.set_prioritized_ips(ips);
        assert_eq!(apply(&mut filter, first), FilterAction::Pass);
        assert_eq!(filter.cookie_verified_counter, 1);
        assert_eq!(apply(&mut filter, first), FilterAction::Drop);
        assert_eq!(apply(&mut filter, second), FilterAction::Pass);
    }

    proptest! {
        #[test]
        fn prop_few_ips_cannot_starve_verified_budget(
            ip_count in 1u16..250,
            rounds in prop::collection::vec(
                (
                    prop_oneof![
                        Just(0u64),
                        999_999_999u64..=1_000_000_000,
                        9_999_999_999u64..=10_000_000_001,
                        0u64..=50_000_000_000,
                    ],
                    any::<u16>(),
                    any::<bool>(),
                ),
                1..16,
            ),
        ) {
            const TOKEN_COST: u64 = 10_000_000_000;
            let config = Config {
                ip_history_capacity: usize::from(ip_count) + 1,
                cookie_cache_capacity: 1,
                ..Config::default()
            };
            let mut filter = configured_filter(&config);
            let state = State::new(DEFAULT_METRICS, config.cookie_cache_capacity);
            let mut now = Duration::ZERO;
            // Every IP receives the same traffic, so one token balance models them all.
            let mut credit = 4 * TOKEN_COST;

            for (elapsed, port, response) in std::iter::once((0, 0, false)).chain(rounds) {
                now += Duration::from_nanos(elapsed);
                filter.tick(now);
                credit = (credit + elapsed).min(4 * TOKEN_COST);
                let allowed = credit / TOKEN_COST;
                credit %= TOKEN_COST;
                let kind = if response {
                    HandshakeKind::Response
                } else {
                    HandshakeKind::Initiation
                };

                // Exhaust the unverified budget before flooding cookie-valid requests.
                let attacker = SocketAddr::from(([10, 0, 0, 0], port));
                for _ in 0..500 {
                    filter.apply(&state, kind, attacker, now, false);
                }
                prop_assert_eq!(
                    filter.apply(&state, kind, attacker, now, false),
                    FilterAction::SendCookie,
                );

                for ip in 0..ip_count {
                    let addr = SocketAddr::from(([10, 0, 0, ip as u8], port));
                    // Together the IPs offer more than the 1,000-message verified budget.
                    for request in 0..=1_000 / u64::from(ip_count) {
                        let expected = if request < allowed {
                            FilterAction::Pass
                        } else {
                            FilterAction::Drop
                        };
                        prop_assert_eq!(filter.apply(&state, kind, addr, now, true), expected);
                    }
                }
                prop_assert!(filter.cookie_verified_counter <= 4 * u64::from(ip_count));
            }

            // Even after the flood, four slots remain for a fresh honest IP in this window.
            let honest = SocketAddr::from(([10, 1, 0, 0], 8080));
            for _ in 0..4 {
                prop_assert_eq!(
                    filter.apply(&state, HandshakeKind::Initiation, honest, now, true),
                    FilterAction::Pass,
                );
            }
        }
    }

    #[test]
    fn test_global_drop_does_not_spend_ip_burst() {
        let config = Config {
            handshake_cookie_verified_rate_limit: 1,
            ip_rate_limit_window: Duration::from_secs(10),
            ..Config::default()
        };
        let mut filter = configured_filter(&config);
        let state = State::new(DEFAULT_METRICS, config.cookie_cache_capacity);
        let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
        let other = SocketAddr::from(([127, 0, 0, 2], 8080));
        let apply = |filter: &mut Filter, addr, now| {
            filter.apply(&state, HandshakeKind::Initiation, addr, now, true)
        };
        assert_eq!(
            apply(&mut filter, other, Duration::ZERO),
            FilterAction::Pass
        );
        assert_eq!(apply(&mut filter, addr, Duration::ZERO), FilterAction::Drop);
        // Admit one message per global reset; the earlier global rejection spent no token.
        for second in 1..=4 {
            let now = Duration::from_secs(second);
            filter.tick(now);
            assert_eq!(apply(&mut filter, addr, now), FilterAction::Pass);
        }
    }

    #[test]
    fn test_zero_ip_refill_interval_disables_limit() {
        let config = Config {
            ip_rate_limit_window: Duration::ZERO,
            ..Config::default()
        };
        let mut filter = configured_filter(&config);
        let state = State::new(DEFAULT_METRICS, config.cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..10 {
            assert_eq!(
                filter.apply(
                    &state,
                    HandshakeKind::Initiation,
                    addr,
                    Duration::ZERO,
                    true
                ),
                FilterAction::Pass
            );
        }
    }

    #[test]
    fn test_basic_pass_no_limits() {
        let mut filter = default_filter();
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::Pass);
    }

    #[test]
    fn test_total_transport_sessions_drops() {
        let total_transport_sessions = 10;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            100,
            100,
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            total_transport_sessions,
            100,
        );
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        for i in 0..total_transport_sessions {
            let addr: SocketAddr = format!("10.0.0.{}:51820", i).parse().unwrap();
            insert_test_transport_session(&mut state, addr);
        }
        let addr = "127.0.0.1:8080".parse().unwrap();
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::Drop);
    }

    #[test]
    fn test_pending_accepted_session_limit_drops() {
        let max_pending_accepted_sessions = 10;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            100,
            100,
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            max_pending_accepted_sessions,
        );
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        for i in 0..max_pending_accepted_sessions {
            let addr: SocketAddr = format!("10.0.0.{}:51820", i).parse().unwrap();
            insert_test_responder_session(&mut state, addr);
        }
        let addr = "127.0.0.1:8080".parse().unwrap();
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::Drop);
    }

    #[test]
    fn test_responses_at_accepted_capacity_retain_other_limits() {
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            0,
            2,
            Duration::from_secs(60),
            Duration::from_secs(10),
            NonZeroU32::new(1).unwrap(),
            1_000,
            1,
            1,
        );
        let mut state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        insert_test_responder_session(&mut state, addr);

        // A full accepted pool does not bypass cookie challenges.
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, addr, Duration::ZERO, false),
            FilterAction::SendCookie
        );
        assert_eq!(filter.cookie_unverified_counter, 0);
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, addr, Duration::ZERO, true),
            FilterAction::Pass
        );
        // The same source still faces the IP cooldown, without consuming budget.
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, addr, Duration::ZERO, true),
            FilterAction::Drop
        );
        assert_eq!(filter.cookie_verified_counter, 1);

        let other = "127.0.0.2:8080".parse().unwrap();
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, other, Duration::ZERO, true),
            FilterAction::Pass
        );
        let third = "127.0.0.3:8080".parse().unwrap();
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, third, Duration::ZERO, true),
            FilterAction::Drop
        );
        assert_eq!(filter.cookie_verified_counter, 2);

        // The transport watermark still rejects responses before cookie handling.
        insert_test_transport_session(&mut state, other);
        assert_eq!(
            filter.apply(&state, HandshakeKind::Response, addr, Duration::ZERO, false),
            FilterAction::Drop
        );
    }

    #[test]
    fn test_unverified_rate_limit_sends_cookie_after_limit() {
        let unverified_rate_limit = 5;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            unverified_rate_limit,
            100,
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..unverified_rate_limit {
            let action = filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false,
            );
            assert_eq!(action, FilterAction::Pass);
        }
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::SendCookie);
        assert_eq!(filter.cookie_unverified_counter, unverified_rate_limit);
    }

    #[test]
    fn test_handshake_rate_limit_drops() {
        let handshake_rate_limit = 5;
        let verified_rate_limit = 2;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            handshake_rate_limit,
            verified_rate_limit,
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..handshake_rate_limit {
            let action = filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false,
            );
            assert_eq!(action, FilterAction::Pass);
        }

        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::SendCookie);

        for i in 0..verified_rate_limit {
            let verified_addr: SocketAddr = format!("127.0.0.{}:8080", i + 2).parse().unwrap();
            let action = filter.apply(
                &state,
                HandshakeKind::Initiation,
                verified_addr,
                Duration::from_secs(61),
                true,
            );
            assert_eq!(action, FilterAction::Pass);
        }

        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::SendCookie);
    }

    #[rstest::rstest]
    #[case::headroom(249, FilterAction::Pass)]
    #[case::exhausted(250, FilterAction::Drop)]
    fn test_verified_budget_starvation_boundary(
        #[case] ip_count: u16,
        #[case] honest_action: FilterAction,
    ) {
        let config = Config {
            ip_history_capacity: usize::from(ip_count) + 1,
            cookie_cache_capacity: 1,
            ..Config::default()
        };
        let mut filter = configured_filter(&config);
        let state = State::new(DEFAULT_METRICS, config.cookie_cache_capacity);
        for ip in 0..ip_count {
            let addr = SocketAddr::from(([10, 0, 0, ip as u8], 8080));
            for _ in 0..4 {
                assert_eq!(
                    filter.apply(
                        &state,
                        HandshakeKind::Initiation,
                        addr,
                        Duration::ZERO,
                        true
                    ),
                    FilterAction::Pass
                );
            }
        }
        assert_eq!(filter.cookie_verified_counter, 4 * u64::from(ip_count));
        let honest = SocketAddr::from(([10, 1, 0, 0], 8080));
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                honest,
                Duration::ZERO,
                true
            ),
            honest_action
        );
    }

    #[test]
    fn test_unverified_rate_limit_does_not_depend_on_verified_budget() {
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            2, // unverified
            0, // verified
            Duration::from_secs(60),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();

        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false
            ),
            FilterAction::SendCookie
        );
    }

    #[test]
    fn test_tick_resets_counter() {
        let handshake_rate_limit = 5;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            handshake_rate_limit,
            handshake_rate_limit,
            Duration::from_secs(1),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..handshake_rate_limit {
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false,
            );
        }
        filter.tick(Duration::from_secs(1));
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::ZERO,
            false,
        );
        assert_eq!(action, FilterAction::Pass);
    }

    #[test]
    fn test_tick_does_not_reset_before_interval() {
        let handshake_rate_limit = 5;
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            handshake_rate_limit,
            handshake_rate_limit,
            Duration::from_secs(10),
            Duration::from_secs(60),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();
        for _ in 0..handshake_rate_limit {
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false,
            );
        }
        filter.tick(Duration::from_secs(5));
        let action = filter.apply(
            &state,
            HandshakeKind::Initiation,
            addr,
            Duration::from_secs(5),
            false,
        );
        assert_eq!(action, FilterAction::SendCookie);
    }

    #[test]
    fn test_drop_does_not_increment_verified_counter() {
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            100,
            2,
            Duration::from_secs(60),
            Duration::from_secs(10),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);

        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                "127.0.0.1:8080".parse().unwrap(),
                Duration::ZERO,
                true,
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                "127.0.0.1:8080".parse().unwrap(),
                Duration::from_secs(1),
                true,
            ),
            FilterAction::Drop
        );
        assert_eq!(filter.cookie_verified_counter, 1);
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                "127.0.0.2:8080".parse().unwrap(),
                Duration::from_secs(2),
                true,
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                "127.0.0.3:8080".parse().unwrap(),
                Duration::from_secs(3),
                true,
            ),
            FilterAction::Drop
        );
        assert_eq!(filter.cookie_verified_counter, 2);
    }

    #[test]
    fn test_send_cookie_does_not_increment_unverified_counter() {
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            1,
            100,
            Duration::from_secs(60),
            Duration::from_secs(10),
            NonZeroU32::new(1).unwrap(),
            1_000,
            100,
            100,
        );
        let state = State::new(DEFAULT_METRICS, Config::default().cookie_cache_capacity);
        let addr = "127.0.0.1:8080".parse().unwrap();

        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::ZERO,
                false
            ),
            FilterAction::Pass
        );
        assert_eq!(filter.cookie_unverified_counter, 1);
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::from_secs(1),
                false
            ),
            FilterAction::SendCookie
        );
        assert_eq!(filter.cookie_unverified_counter, 1);
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr,
                Duration::from_secs(2),
                false
            ),
            FilterAction::SendCookie
        );
        assert_eq!(filter.cookie_unverified_counter, 1);
    }

    #[test]
    fn test_ip_rate_limit_check_does_not_refresh_lru_recency() {
        let mut filter = Filter::new(
            DEFAULT_METRICS,
            100,
            100,
            Duration::from_secs(60),
            Duration::from_secs(30),
            NonZeroU32::new(1).unwrap(),
            2,
            100,
            100,
        );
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
                true
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr2,
                Duration::from_secs(20),
                true
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr1,
                Duration::from_secs(25),
                true
            ),
            FilterAction::Drop
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr3,
                Duration::from_secs(40),
                true
            ),
            FilterAction::Pass
        );
        assert_eq!(
            filter.apply(
                &state,
                HandshakeKind::Initiation,
                addr2,
                Duration::from_secs(41),
                true
            ),
            FilterAction::Drop
        );
    }
}
