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

use std::net::Ipv4Addr;

use monad_types::DEFAULT_MTU;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeNetworkConfig {
    pub bind_address_host: Ipv4Addr,
    pub bind_address_port: Option<u16>,
    pub bind_address_tcp_port: Option<u16>,
    pub authenticated_bind_address_port: u16,
    /// Deprecated. Direct UDP uses the authenticated UDP port.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub direct_udp_bind_address_port: Option<u16>,
    pub encrypted_tcp_bind_address_port: Option<u16>,

    /// Enable Direct UDP sending and advertise support in the signed name record.
    /// Receive support remains available when false.
    #[serde(default)]
    pub enable_direct_udp: bool,

    pub max_rtt_ms: u64,

    /// Global UDP egress bandwidth limit in megabits per second.
    pub max_mbps: u16,

    /// Per-peer UDP egress bandwidth limit in megabits per second.
    #[serde(default = "default_peer_max_mbps")]
    pub peer_max_mbps: u16,

    #[serde(default = "default_buffer_size")]
    pub buffer_size: Option<usize>,

    #[serde(default = "default_mtu")]
    pub mtu: u16,

    #[serde(default = "default_udp_message_max_age_ms")]
    pub udp_message_max_age_ms: u64,

    #[serde(default = "default_tcp_connections_limit")]
    pub tcp_connections_limit: usize,

    #[serde(default = "default_tcp_per_ip_connections_limit")]
    pub tcp_per_ip_connections_limit: usize,

    #[serde(default = "default_tcp_rate_limit_rps")]
    pub tcp_rate_limit_rps: u32,

    #[serde(default = "default_tcp_rate_limit_burst")]
    pub tcp_rate_limit_burst: u32,

    #[serde(default = "default_signature_verifications_per_second")]
    pub signature_verifications_per_second: u32,

    #[serde(default = "default_enable_udp_mutishot")]
    pub enable_udp_multishot: bool,

    /// Number of independent UDP transmit workers.
    ///
    /// Pacing and priority are applied before batches enter the shared dispatch queue.
    /// Workers have no private queues; thread scheduling can reorder sends across
    /// batches and priority classes. The kernel may also buffer packets.
    #[serde(default = "default_udp_tx_workers")]
    pub udp_tx_workers: usize,
}

fn default_mtu() -> u16 {
    DEFAULT_MTU
}

fn default_peer_max_mbps() -> u16 {
    1_000
}

fn default_buffer_size() -> Option<usize> {
    // recommended value at the time of the commit
    Some(62_500_000)
}

fn default_udp_message_max_age_ms() -> u64 {
    10_000 // 10 seconds in milliseconds
}

fn default_tcp_connections_limit() -> usize {
    100
}

fn default_tcp_per_ip_connections_limit() -> usize {
    5
}

fn default_tcp_rate_limit_rps() -> u32 {
    1000
}

fn default_tcp_rate_limit_burst() -> u32 {
    200
}

fn default_signature_verifications_per_second() -> u32 {
    4_000
}

fn default_enable_udp_mutishot() -> bool {
    true
}

fn default_udp_tx_workers() -> usize {
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(rates: &str) -> NodeNetworkConfig {
        toml::from_str(&format!(
            r#"
            bind_address_host = "0.0.0.0"
            authenticated_bind_address_port = 8001
            max_rtt_ms = 300
            {rates}
            "#
        ))
        .unwrap()
    }

    #[test]
    fn legacy_direct_udp_bind_port_is_accepted() {
        let config = parse("max_mbps = 2000\ndirect_udp_bind_address_port = 8002");
        assert_eq!(config.direct_udp_bind_address_port, Some(8002));
    }

    #[test]
    fn udp_peer_bandwidth_defaults_to_one_gbps() {
        let config = parse("max_mbps = 2000");
        assert_eq!((config.max_mbps, config.peer_max_mbps), (2_000, 1_000));
        assert_eq!(config.udp_tx_workers, 1);
    }

    #[test]
    fn udp_bandwidth_is_configurable() {
        let config = parse("max_mbps = 2000\npeer_max_mbps = 500\nudp_tx_workers = 8");
        assert_eq!((config.max_mbps, config.peer_max_mbps), (2_000, 500));
        assert_eq!(config.udp_tx_workers, 8);
    }
}
