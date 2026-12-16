# Universal transaction type 0x40

The baseline supports one sender-paid call or contract creation, ECDSA authentication, and an optional access list. Consensus selects the execution revision from the proposed block timestamp in seconds. Native transactions are valid starting at `V_NEXT`. Built-in devnet activates at timestamp zero. Mainnet, testnet and Hive have no scheduled activation. For a private fork, align `execution_v_next_activation` with execution's devnet fork timestamp. The single-node Compose overlay configures execution and genesis for activation at zero.

## Signed bytes and storage

The transaction hash is Keccak-256 of `0x40 || RLP([chain_id, features])`. Feature keys are unique and strictly ascending. The signing digest uses the same encoding with an empty list in place of the ECDSA signature.

| Key | Value |
| --- | --- |
| `0x01` | Nonce (uint64) |
| `0x02` | Gas limit (uint64) |
| `0x03` | Call fields in order: `0x08` destination (empty for creation), `0x09` value (uint256), `0x0a` input bytes |
| `0x04` | Optional access list. Omitted and explicitly empty lists have distinct signatures and hashes. |
| `0x06` | ECDSA signature `[y_parity, r, s]` |
| `0x07` | Inclusion bid `[max_priority_fee_per_gas, max_fee_per_gas]` (uint128 each) |

The chain ID is a uint64. Typed items use Ethereum byte-string framing inside block and network lists. Consensus computes the transaction root from the canonical typed envelopes. A native receipt is `0x40 || RLP([status, cumulativeGasUsed, logsBloom, logs])`. The status is zero or one and the receipt has exactly four fields.

## RPC boundary

Submit `0x40 || RLP([chain_id, features, []])` through the raw-send methods. Raw transaction lookups return the two-field canonical envelope. Structurally valid submissions with unsupported feature keys such as `0x05`, `0x0b`, `0x0c` and `0x0d` produce RPC error `-32010`.

Executed native transactions expose the ordinary Ethereum transaction fields. An absent access list is displayed as `accessList: []`, and `authorizationList` is an empty array. The transaction object omits `calls` and `feePayer`. Consumers reconstructing a hash must preserve the signed access-list presence.
