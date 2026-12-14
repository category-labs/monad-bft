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

mod eth_swarm_common;

use std::time::Duration;

use eth_swarm_common::{generate_eth_swarm, EthSwarm, CHAIN_PARAMS};
use monad_chain_config::{revision::MockChainRevision, MockChainConfig};
use monad_consensus_types::{
    block::{BlockPolicy, BlockPolicyError, ConsensusFullBlock},
    block_validator::BlockValidator,
    metrics::Metrics,
};
use monad_eth_block_policy::EthBlockPolicy;
use monad_eth_block_validator::EthBlockValidator;
use monad_eth_types::EthExecutionProtocol;
use monad_mock_swarm::{swarm_relation::SwarmRelation, terminator::UntilTerminator};
use monad_types::{SeqNum, GENESIS_SEQ_NUM};
use monad_updaters::{ledger::MockableLedger, txpool::ByzantineConfig};
use test_case::test_case;

type SignatureType = <EthSwarm as SwarmRelation>::SignatureType;
type SignatureCollectionType = <EthSwarm as SwarmRelation>::SignatureCollectionType;
type StateRead = <EthSwarm as SwarmRelation>::ExecutionStateReadType;
type Policy =
    EthBlockPolicy<SignatureType, SignatureCollectionType, MockChainConfig, MockChainRevision>;
type Validator = EthBlockValidator<SignatureType, SignatureCollectionType>;

#[test_case(false; "equal_to_root")]
#[test_case(true; "older_than_root")]
fn root_child_timestamp_must_increase(older: bool) {
    let mut swarm = generate_eth_swarm(4, [], |_| ByzantineConfig::default());
    let mut terminator = UntilTerminator::new()
        .until_block(10)
        .until_tick(Duration::from_secs(30));
    while swarm.step_until(&mut terminator).is_some() {}

    let node = swarm.states().values().next().unwrap();
    let consensus = node.state.consensus().expect("swarm must finish syncing");
    let tree = consensus.blocktree();
    let root = *tree.root();
    assert!(root.seq_num >= SeqNum(10), "swarm must commit past genesis");
    assert!(root.timestamp_ns > 1);
    let path = tree
        .get_blocks_on_path_from_root(&consensus.get_high_certificate().qc().get_block_id())
        .unwrap();
    let child = (*path.first().expect("root must have a child")).clone();
    assert_eq!(child.get_parent_id(), root.block_id);
    assert_eq!(child.get_seq_num(), root.seq_num + SeqNum(1));
    let mut extending = tree.get_blocks_on_path_from_root(&child.get_id()).unwrap();
    extending.pop().unwrap();
    assert!(extending.is_empty());

    let config = MockChainConfig::new(&CHAIN_PARAMS);
    let mut state_read = node.state.state_read().clone();
    let mut policy = Policy::new(GENESIS_SEQ_NUM, 4);
    // Rebuild the committed cache from the real swarm ledger so that the
    // unmodified child passes all policy checks, not just timestamp validation.
    for block in node.executor.ledger().get_finalized_blocks().values() {
        if block.get_seq_num() > root.seq_num {
            break;
        }
        let (header, body) = block.clone().split();
        let validated = <Validator as BlockValidator<
            SignatureType,
            SignatureCollectionType,
            EthExecutionProtocol,
            Policy,
            StateRead,
            MockChainConfig,
            MockChainRevision,
        >>::validate(
            &Validator::default(),
            header,
            body,
            None,
            &config,
            &mut Metrics::default(),
        )
        .unwrap();
        <Policy as BlockPolicy<
            SignatureType,
            SignatureCollectionType,
            EthExecutionProtocol,
            StateRead,
            MockChainConfig,
            MockChainRevision,
        >>::update_committed_block(&mut policy, &validated);
    }
    assert_eq!(policy.get_last_commit(), root.seq_num);
    assert!(policy
        .check_coherency(&child, vec![], root, &mut state_read, &config)
        .is_ok());

    // Keep the parent QC, sequence number, body and execution results intact.
    // Only change the timestamp, after block validation, to isolate coherency.
    let mut invalid = child;
    let (mut header, body) = invalid.block.split();
    header.timestamp_ns = root.timestamp_ns - u128::from(older);
    invalid.block = ConsensusFullBlock::new(header, body).unwrap();
    assert!(
        matches!(
            policy.check_coherency(&invalid, vec![], root, &mut state_read, &config),
            Err(BlockPolicyError::TimestampError)
        ),
        "a child of the committed root must have a strictly newer timestamp"
    );
}
