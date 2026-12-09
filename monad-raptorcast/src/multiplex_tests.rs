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

//! These tests use real IPv4 sockets and the production discovery and Wireauth
//! state machines.

use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    task::Poll,
    time::Duration,
};

use alloy_rlp::{RlpDecodable, RlpEncodable};
use bytes::Bytes;
use futures::{future::poll_fn, Stream};
use monad_dataplane::udp::DEFAULT_MTU;
use monad_executor::{Executor, MetricDef};
use monad_executor_glue::{Message, RouterCommand};
use monad_leanudp::metrics::COUNTER_LEANUDP_ERROR_INVALID_HEADER;
use monad_node_config::{FullNodeConfig, FullNodeRaptorCastConfig};
use monad_peer_discovery::{
    discovery::{PeerDiscovery, PeerDiscoveryBuilder},
    driver::PeerDiscoveryDriver,
    Capability, MonadNameRecord, NameRecord,
};
use monad_secp::{KeyPair, PubKey as SecpPubKey, SecpSignature};
use monad_types::{Epoch, NodeId, Round, RouterTarget, Stake, UdpPriority};
use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;

use crate::{
    auth::{metrics::UDP_METRICS, AuthenticatedSocketHandle, NopScore, Protocol, WireAuthProtocol},
    config::RaptorCastConfig,
    create_dataplane_for_tests, dummy_proposer_schedule,
    message::OutboundRouterMessage,
    metrics::*,
    raptorcast_secondary::SecondaryRaptorCastModeConfig,
    RaptorCast, RaptorCastEvent, TX_FORWARD_DIRECT_UDP_MAX_MESSAGE_SIZE_BYTES,
};

const DEFAULT_SIG_VERIFICATION_RATE_LIMIT: u32 = 10_000;
#[derive(Clone, RlpEncodable, RlpDecodable)]
struct Payload {
    bytes: Bytes,
}

impl Message for Payload {
    type NodeIdPubKey = SecpPubKey;
    type Event = (NodeId<SecpPubKey>, Bytes);
    fn event(self, from: NodeId<SecpPubKey>) -> Self::Event {
        (from, self.bytes)
    }
}

type Router = RaptorCast<
    SecpSignature,
    Payload,
    Payload,
    RaptorCastEvent<(NodeId<SecpPubKey>, Bytes), SecpSignature>,
    PeerDiscovery<SecpSignature>,
    WireAuthProtocol,
    NopScore<NodeId<SecpPubKey>>,
>;

fn create_raptorcast_config(
    keypair: Arc<KeyPair>,
    sig_verification_rate_limit: u32,
) -> RaptorCastConfig<SecpSignature> {
    RaptorCastConfig {
        shared_key: keypair,
        mtu: DEFAULT_MTU,
        udp_message_max_age_ms: u64::MAX,
        sig_verification_rate_limit,
        primary_instance: Default::default(),
        secondary_instance: FullNodeRaptorCastConfig {
            enable_publisher: false,
            enable_client: false,
            raptor10_fullnode_redundancy_factor: 2f32,
            full_nodes_prioritized: FullNodeConfig { identities: vec![] },
            round_span: Round(10),
            invite_lookahead: Round(5),
            max_invite_wait: Round(3),
            deadline_round_dist: Round(3),
            init_empty_round_span: Round(1),
            max_group_size: 10,
            max_num_group: 5,
            invite_future_dist_min: Round(1),
            invite_future_dist_max: Round(5),
            invite_accept_heartbeat_ms: 100,
        },
        enable_direct_udp: false,
    }
}

struct Pair {
    routers: [Router; 2],
    ids: [NodeId<SecpPubKey>; 2],
    records: [MonadNameRecord<SecpSignature>; 2],
    events: [Vec<(NodeId<SecpPubKey>, Bytes)>; 2],
}

impl Pair {
    fn new(direct_udp: [bool; 2]) -> Self {
        let keys = [1u8, 2].map(|seed| Arc::new(KeyPair::from_bytes(&mut [seed; 32]).unwrap()));
        let ids = keys.each_ref().map(|key| NodeId::new(key.pubkey()));
        let dataplanes = [create_dataplane_for_tests(), create_dataplane_for_tests()];
        let records = std::array::from_fn(|i| {
            let mut record = NameRecord::new(
                Ipv4Addr::LOCALHOST,
                dataplanes[i].tcp_addr.port(),
                None,
                dataplanes[i].auth_addr.port(),
                0,
                1,
            );
            if direct_udp[i] {
                record.set_capability(Capability::DirectUdp);
            }
            MonadNameRecord::new(record, &*keys[i])
        });
        let mut index = 0;
        let routers = dataplanes.map(|dataplane| {
            let i = index;
            index += 1;
            let builder = PeerDiscoveryBuilder {
                self_id: ids[i],
                self_record: records[i].clone(),
                current_round: Round(0),
                current_epoch: Epoch(0),
                epoch_validators: BTreeMap::from([(Epoch(0), ids.into())]),
                pinned_full_nodes: Default::default(),
                prioritized_full_nodes: Default::default(),
                bootstrap_peers: BTreeMap::from([(ids[1 - i], records[1 - i].clone())]),
                refresh_period: Duration::from_millis(100),
                request_timeout: Duration::from_secs(2),
                unresponsive_prune_threshold: 10,
                last_participation_prune_threshold: Round(100),
                min_num_peers: 0,
                max_num_peers: 10,
                max_group_size: 10,
                enable_publisher: false,
                enable_client: false,
                rng: ChaCha8Rng::seed_from_u64(i as u64),
                persisted_peers_path: Default::default(),
                ping_rate_limit_per_second: 1_000,
            };
            let mut config =
                create_raptorcast_config(keys[i].clone(), DEFAULT_SIG_VERIFICATION_RATE_LIMIT);
            config.enable_direct_udp = direct_udp[i];
            let protocol = WireAuthProtocol::new(&UDP_METRICS, Default::default(), keys[i].clone());
            let mut router = Router::new(
                config,
                SecondaryRaptorCastModeConfig::None,
                dataplane.tcp_socket,
                (dataplane.authenticated_socket, protocol),
                NopScore::new(),
                dataplane.control,
                Arc::new(Mutex::new(PeerDiscoveryDriver::new(builder))),
                Epoch(0),
                dummy_proposer_schedule(),
            );
            router.exec(vec![RouterCommand::AddEpochValidatorSet {
                epoch: Epoch(0),
                epoch_start: Round(0),
                validator_set: ids.map(|id| (id, Stake::ONE)).into(),
            }]);
            router
        });
        Self {
            routers,
            ids,
            records,
            events: Default::default(),
        }
    }

    async fn until(&mut self, mut done: impl FnMut(&Self) -> bool) {
        tokio::time::timeout(
            Duration::from_secs(10),
            poll_fn(|cx| {
                'routers: for i in 0..2 {
                    for _ in 0..32 {
                        match Pin::new(&mut self.routers[i]).poll_next(cx) {
                            Poll::Ready(Some(RaptorCastEvent::Message(event))) => {
                                self.events[i].push(event)
                            }
                            Poll::Ready(Some(_)) => {}
                            Poll::Ready(None) => panic!("router stopped"),
                            Poll::Pending => continue 'routers,
                        }
                    }
                    // A router that hit the quota did not return Pending.
                    cx.waker().wake_by_ref();
                }
                if done(self) {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap_or_else(|_| {
            panic!(
                "real-socket test timed out: events {:?}, capabilities {:?}, connected {:?}",
                self.events,
                [
                    self.peer_supports_direct_udp(0),
                    self.peer_supports_direct_udp(1)
                ],
                (0..2)
                    .map(|i| self.routers[i].is_connected_to(
                        &SocketAddr::V4(self.records[1 - i].name_record.authenticated_udp_socket()),
                        &self.ids[1 - i].pubkey()
                    ))
                    .collect::<Vec<_>>()
            )
        });
    }

    async fn ready(&mut self) {
        self.until(|pair| {
            (0..2).all(|i| {
                pair.routers[i]
                    .peer_discovery_driver
                    .lock()
                    .unwrap()
                    .get_name_record(&pair.ids[1 - i])
                    .is_some()
                    && pair.routers[i].is_connected_to(
                        &SocketAddr::V4(pair.records[1 - i].name_record.authenticated_udp_socket()),
                        &pair.ids[1 - i].pubkey(),
                    )
            })
        })
        .await;
    }

    fn peer_supports_direct_udp(&self, i: usize) -> bool {
        self.routers[i]
            .peer_discovery_driver
            .lock()
            .unwrap()
            .get_name_record(&self.ids[1 - i])
            .is_some_and(|record| record.name_record.check_capability(Capability::DirectUdp))
    }

    fn send(&mut self, i: usize, target: RouterTarget<SecpPubKey>, data: Bytes) {
        self.routers[i].exec(vec![RouterCommand::Publish {
            target,
            message: Payload { bytes: data },
        }]);
    }

    fn metric(&self, i: usize, metric: &'static MetricDef) -> u64 {
        self.routers[i]
            .metrics()
            .into_inner()
            .into_iter()
            .find_map(|(name, value, _)| (name == metric.name).then_some(value))
            .unwrap_or_else(|| panic!("missing metric {}", metric.name))
    }
}

#[tokio::test]
async fn shared_port_interleaves_raptorcast_and_fragmented_direct_udp() {
    let mut pair = Pair::new([true, true]);
    pair.ready().await;
    // Routing must preserve the signed capability advertisements.
    let records = pair.records.clone();
    let large = Bytes::from(vec![0x41; 256 * 1024]);
    let small = Bytes::from_static(b"ordinary raptorcast bytes");
    pair.send(
        0,
        RouterTarget::DirectPointToPoint(pair.ids[1]),
        large.clone(),
    );
    pair.send(0, RouterTarget::PointToPoint(pair.ids[1]), small.clone());
    pair.send(
        1,
        RouterTarget::DirectPointToPoint(pair.ids[0]),
        Bytes::from_static(b"return path"),
    );
    pair.until(|pair| pair.events[1].len() == 2 && pair.events[0].len() == 1)
        .await;
    assert!(pair.events[1].contains(&(pair.ids[0], large)));
    assert!(pair.events[1].contains(&(pair.ids[0], small)));
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_SENT),
        1
    );
    assert_eq!(
        pair.metric(1, COUNTER_RAPTORCAST_MULTIPLEX_DIRECT_UDP_RECEIVED),
        1
    );
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_FALLBACK),
        0
    );
    assert_eq!(
        pair.metric(1, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_SENT),
        1
    );
    for i in 0..2 {
        assert_eq!(
            pair.routers[i]
                .peer_discovery_driver
                .lock()
                .unwrap()
                .get_name_record(&pair.ids[1 - i]),
            Some(&records[1 - i])
        );
    }
}

#[tokio::test]
async fn direct_udp_uses_the_signed_endpoint_when_another_session_is_newer() {
    let mut pair = Pair::new([true, true]);
    pair.ready().await;
    let peer = pair.ids[1];
    let public_key = peer.pubkey();
    let signed_addr = SocketAddr::V4(pair.records[1].name_record.authenticated_udp_socket());

    let dataplane = create_dataplane_for_tests();
    let other_addr = SocketAddr::V4(dataplane.auth_addr);
    let protocol = WireAuthProtocol::new(
        &UDP_METRICS,
        Default::default(),
        pair.routers[1].signing_key.clone(),
    );
    let mut other_socket = AuthenticatedSocketHandle::new(dataplane.authenticated_socket, protocol);
    let sender = &mut pair.routers[0].udp_socket;
    sender.connect(&public_key, other_addr, 2).unwrap();
    sender.flush();

    tokio::select! {
        () = pair.until(|pair| {
            pair.routers[0].udp_socket.get_socket_by_public_key(&public_key) == Some(other_addr)
        }) => {}
        packet = other_socket.recv() => panic!("unexpected data during the handshake: {}", packet.is_ok()),
    }
    assert!(pair.routers[0].is_connected_to(&signed_addr, &public_key));

    let payload = Bytes::from_static(b"signed endpoint");
    pair.send(0, RouterTarget::DirectPointToPoint(peer), payload.clone());
    tokio::select! {
        () = pair.until(|pair| pair.events[1].len() == 1) => {}
        _ = other_socket.recv() => panic!("Direct UDP used the unsigned endpoint"),
    }
    assert_eq!(pair.events[1][0], (pair.ids[0], payload));
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_SENT),
        1
    );
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_FALLBACK),
        0
    );
}

#[tokio::test]
async fn prepared_receiver_dispatches_tags_and_drops_unknown_or_malformed_frames() {
    let mut pair = Pair::new([false, false]);
    pair.ready().await;
    let addr = SocketAddr::V4(pair.records[1].name_record.authenticated_udp_socket());
    let socket = &mut pair.routers[0].udp_socket;
    socket
        .write_with_protocol(
            addr,
            255u8,
            Bytes::from_static(b"unknown"),
            UdpPriority::Regular,
        )
        .unwrap();
    socket
        .write_with_protocol(
            addr,
            Protocol::DirectUdp,
            Bytes::from_static(b"bad"),
            UdpPriority::Regular,
        )
        .unwrap();
    // The opt-out gates outbound routing. Inject a valid frame to exercise receive-only mode.
    let payload = OutboundRouterMessage::<Payload, SecpSignature>::AppMessage(Payload {
        bytes: Bytes::from_static(b"prepared decoder"),
    })
    .try_serialize()
    .unwrap();
    let router = &mut pair.routers[0];
    let packets = router
        .multiplexed_direct_udp
        .frame(payload)
        .unwrap()
        .collect::<Vec<_>>();
    for packet in packets {
        router
            .udp_socket
            .write_with_protocol(addr, Protocol::DirectUdp, packet, UdpPriority::Regular)
            .unwrap();
    }
    pair.send(
        0,
        RouterTarget::PointToPoint(pair.ids[1]),
        Bytes::from_static(b"legacy still works"),
    );
    pair.until(|pair| {
        pair.events[1].len() >= 2
            && pair.metric(1, COUNTER_RAPTORCAST_MULTIPLEX_UNKNOWN_PROTOCOL) > 0
            && pair.metric(1, COUNTER_LEANUDP_ERROR_INVALID_HEADER) > 0
    })
    .await;
    assert_eq!(pair.events[1].len(), 2);
    assert_eq!(pair.metric(1, COUNTER_LEANUDP_ERROR_INVALID_HEADER), 1);
    assert_eq!(
        pair.metric(1, COUNTER_RAPTORCAST_MULTIPLEX_UNKNOWN_PROTOCOL),
        1
    );
    assert_eq!(
        pair.metric(1, COUNTER_RAPTORCAST_MULTIPLEX_DIRECT_UDP_RECEIVED),
        1
    );
    assert!(pair.events[1].contains(&(pair.ids[0], Bytes::from_static(b"prepared decoder"))));
    assert!(pair.events[1].contains(&(pair.ids[0], Bytes::from_static(b"legacy still works"))));
}

#[tokio::test]
async fn shared_port_rejects_oversize_and_preserves_subsequent_delivery() {
    let mut pair = Pair::new([true, true]);
    pair.ready().await;
    // The limit applies to the serialized application message, including RLP.
    pair.send(
        0,
        RouterTarget::DirectPointToPoint(pair.ids[1]),
        Bytes::from(vec![0x41; TX_FORWARD_DIRECT_UDP_MAX_MESSAGE_SIZE_BYTES]),
    );
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_OVERSIZE),
        1
    );
    assert_eq!(
        pair.metric(0, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_SENT),
        0
    );
    pair.send(
        0,
        RouterTarget::DirectPointToPoint(pair.ids[1]),
        Bytes::from_static(b"after oversize"),
    );
    pair.until(|pair| pair.events[1].len() == 1).await;
    assert_eq!(
        pair.events[1][0],
        (pair.ids[0], Bytes::from_static(b"after oversize"))
    );
}

#[tokio::test]
async fn mismatched_direct_udp_capabilities_fall_back_to_raptorcast() {
    let mut pair = Pair::new([true, false]);
    pair.ready().await;
    pair.until(|pair| !pair.peer_supports_direct_udp(0) && pair.peer_supports_direct_udp(1))
        .await;

    let payload = Bytes::from_static(b"fallback payload");
    for i in 0..2 {
        pair.send(
            i,
            RouterTarget::DirectPointToPoint(pair.ids[1 - i]),
            payload.clone(),
        );
    }
    pair.until(|pair| pair.events[0].len() == 1 && pair.events[1].len() == 1)
        .await;

    for i in 0..2 {
        assert_eq!(pair.events[i][0], (pair.ids[1 - i], payload.clone()));
        assert_eq!(
            pair.metric(i, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_FALLBACK),
            1
        );
        assert_eq!(
            pair.metric(i, COUNTER_RAPTORCAST_DIRECT_UDP_FORWARD_SENT),
            0
        );
    }
}
