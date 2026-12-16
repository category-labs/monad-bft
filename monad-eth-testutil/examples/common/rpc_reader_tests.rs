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

use alloy_consensus::{transaction::Recovered, SignableTransaction, TxEip1559};
use alloy_eips::Typed2718;
use alloy_primitives::{Address, Bloom, Signature};
use alloy_rpc_client::ReqwestClient;
use alloy_rpc_types::BlockTransactions;
use alloy_transport::mock::Asserter;
use monad_transaction::{rpc, TxEnvelope, TxMonad};
use serde_json::{json, Value};

use super::RpcRequestGenerator;

pub(super) fn mixed_block() -> rpc::Block {
    let signature = Signature::test_signature();
    let txs: [TxEnvelope; 2] = [
        TxEip1559::default().into_signed(signature).into(),
        TxMonad {
            max_fee_per_gas: 1,
            max_priority_fee_per_gas: 1,
            ..Default::default()
        }
        .into_signed(signature)
        .into(),
    ];
    let transactions = txs
        .into_iter()
        .map(|tx| {
            rpc::Transaction::from_transaction(
                Recovered::new_unchecked(tx, Address::ZERO),
                Default::default(),
            )
        })
        .collect();
    rpc::Block {
        transactions: BlockTransactions::Full(transactions),
        ..Default::default()
    }
}

pub(super) fn projected_transaction(tx: &rpc::Transaction) -> Value {
    let mut json = serde_json::to_value(tx).unwrap();
    if tx.inner.is_monad() {
        assert!(tx.inner.as_monad().unwrap().tx().access_list.is_none());
        json["accessList"] = json!([]);
        json["authorizationList"] = json!([]);
        json["gasPrice"] = json!("0x1");
    }
    json
}

pub(super) fn receipts(block: &rpc::Block) -> Vec<Value> {
    block
        .transactions
        .txns()
        .map(|tx| {
            json!({
                "type": format!("{:#x}", tx.inner.ty()),
                "transactionHash": tx.inner.tx_hash(),
                "status": "0x1",
                "logsBloom": Bloom::ZERO,
                "logs": [],
                "from": Address::ZERO,
                "cumulativeGasUsed": "0x5208",
                "gasUsed": "0x5208",
                "effectiveGasPrice": "0x1"
            })
        })
        .collect()
}

#[tokio::test]
async fn reads_full_mixed_blocks_and_receipts() {
    let block = mixed_block();
    let asserter = Asserter::new();
    let mut full = serde_json::to_value(&block).unwrap();
    full["transactions"] = Value::Array(
        block
            .transactions
            .txns()
            .map(projected_transaction)
            .collect(),
    );
    let native = block
        .transactions
        .txns()
        .find(|tx| tx.inner.is_monad())
        .unwrap();
    asserter.push_success(&full);
    asserter.push_success(&receipts(&block));
    asserter.push_success(&projected_transaction(native));
    let client = ReqwestClient::mocked(asserter);
    assert_eq!(
        RpcRequestGenerator::get_block_by_number(&client, 1)
            .await
            .unwrap(),
        block
    );
    let result = RpcRequestGenerator::get_block_receipts(&client, 1)
        .await
        .unwrap();
    assert_eq!(
        result.iter().map(|r| r.inner.ty()).collect::<Vec<_>>(),
        [2, 0x40]
    );
    let lookup: rpc::Transaction = client
        .request("eth_getTransactionByHash", [native.inner.tx_hash()])
        .await
        .unwrap();
    assert_eq!(lookup.inner.tx_hash(), native.inner.tx_hash());
    assert!(lookup.inner.as_monad().unwrap().tx().access_list.is_none());
    assert_eq!(lookup.effective_gas_price, Some(1));
}
