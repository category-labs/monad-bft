# Universal transaction type 0x40

The baseline supports one sender-paid call or contract creation, ECDSA authentication, and an optional access list. Flexible authentication Level 1 adds a declared sender and authentication with an ML-DSA-65 or SLH-DSA-SHA2-128s key in place of the ECDSA signature. Consensus selects the execution revision from the proposed block timestamp in seconds. Native transactions are valid starting at `V_NEXT`. Built-in devnet activates at timestamp zero. Mainnet, testnet and Hive have no scheduled activation. For a private fork, align `execution_v_next_activation` with execution's devnet fork timestamp. The single-node Compose overlay configures execution and genesis for activation at zero.

## Signed bytes and storage

The transaction hash is Keccak-256 of `0x40 || RLP([chain_id, features])`. Feature keys are unique and strictly ascending. The ECDSA signing digest uses the same encoding with an empty list in place of the ECDSA signature; the `FLEX_AUTH` signing digest empties only its signature bytes.

| Key | Value |
| --- | --- |
| `0x01` | Nonce (uint64) |
| `0x02` | Gas limit (uint64) |
| `0x03` | Call fields in order: `0x08` destination (empty for creation), `0x09` value (uint256), `0x0a` input bytes |
| `0x04` | Optional access list. Omitted and explicitly empty lists have distinct signatures and hashes. |
| `0x06` | ECDSA signature `[y_parity, r, s]` |
| `0x07` | Inclusion bid `[max_priority_fee_per_gas, max_fee_per_gas]` (uint128 each) |
| `0x0b` | `FLEX_AUTH` `[scheme_id, pp, auth_data]`: the scheme, its public key and a signature over the signing digest |
| `0x0c` | `SENDER`: the sender's address |

The chain ID is a uint64. Typed items use Ethereum byte-string framing inside block and network lists. Consensus computes the transaction root from the canonical typed envelopes. A native receipt is `0x40 || RLP([status, cumulativeGasUsed, logsBloom, logs])`. The status is zero or one and the receipt has exactly four fields.

## Authentication

A transaction carries exactly one of `0x06` and `0x0b`. `FLEX_AUTH` requires `SENDER`, which must be `keccak256(scheme_id || pp)[12:]`. Next to an ECDSA signature `SENDER` is optional and must equal the recovered signer. Both need flexible authentication, active from `V_NEXT` with schemes `0x01` (ML-DSA-65: 1,952-byte key, 3,309-byte signature) and `0x02` (SLH-DSA-SHA2-128s: 32-byte key, 7,856-byte signature). An inactive feature fails static validation with `FeatureNotActive`, an inactive scheme with `UnknownAuthScheme`, and a wrong key or signature length with `InvalidAuthLength`. Authentication costs no gas: intrinsic and floor gas ignore the key and signature, as execution does.

Consensus recovers ECDSA signers with libsecp256k1 and checks `SENDER` with `TxEnvelope::authenticate_recovered`. It verifies `FLEX_AUTH` signatures with execution's shared verifier, which `monad-node` passes to the txpool and the block validator as a `SharedFlexVerifier`; tests and mocks without the C++ library pass one that rejects every flexible authentication signature.

- **Txpool:** the executor checks the scheme, the lengths and that `SENDER` is the key's address, without verifying. The pool then applies static validation, the balance check, the nonce and duplicate checks, and verifies the remaining signatures in parallel before inserting, forwarding or preloading anything. A failed signature drops as `InvalidSignature`; a `SENDER` that is not the signer or the key's address drops as `SenderMismatch` or `AuthAddressMismatch`, appended to the drop reasons shared with monad-rpc.
- **Block validation:** the proposal byte limit and the type, feature and scheme checks run before any signature is checked. Failures map to `TxnError::AuthenticationError`.
- **Committed blocks:** the archive, the indexer and the state readers take the sender with `TxEnvelope::committed_sender`, which trusts `SENDER` because the block was already authenticated.

The proposal byte limit, 1.5 MB, binds before gas: a block holds about 280 ML-DSA-65 or 185 SLH-DSA-SHA2-128s transfers.

To send flexibly authenticated transactions to a test network, use `monad-scripts/flex-auth/flex-auth-tx.py`, which needs only OpenSSL 3.5 or later.

## RPC boundary

Submit `0x40 || RLP([chain_id, features, []])` through the raw-send methods. Raw transaction lookups return the two-field canonical envelope. Structurally valid submissions with unsupported feature keys such as `0x05` and `0x0d` produce RPC error `-32010`.

Executed native transactions expose the ordinary Ethereum transaction fields, with `SENDER` as `from`; a flexibly authenticated transaction shows `v`, `r`, `s` and `yParity` as zero. An absent access list is displayed as `accessList: []`, and `authorizationList` is an empty array. The transaction object omits `calls` and `feePayer`. Consumers reconstructing a hash must preserve the signed access-list presence.
