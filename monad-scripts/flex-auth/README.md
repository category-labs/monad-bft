# Flexible authentication test transactions

`flex-auth-tx.py` creates flexible authentication (`FLEX_AUTH`) accounts and sends their type 0x40 transactions to a test network. It needs Python 3.9 or later and OpenSSL 3.5 or later, nothing else. Set `OPENSSL` if `openssl` is older. Keys come from seeds passed on the command line, so use it only for test networks.

## On a devnet

Run a network whose execution and consensus enable `V_NEXT`, as the single-node overlay `docker/single-node/nets/compose.type40.yaml` does from genesis, with an RPC built from category-labs/monad-services#53.

1. Create an account. This prints a new seed, the address and the public key:

   ```bash
   monad-scripts/flex-auth/flex-auth-tx.py account --scheme ml-dsa-65 --new
   ```

2. Fund the address from a funded account with any wallet, for example `cast send <address> --value 10ether`.
3. Send a transfer and wait for it:

   ```bash
   monad-scripts/flex-auth/flex-auth-tx.py send --rpc http://localhost:8080 \
       --scheme ml-dsa-65 --seed <seed> \
       --to 0x1111111111111111111111111111111111111111 --value 1000000000000000000 --wait
   ```

`send` reads the chain ID, the pending nonce and the fees from the RPC, and estimates gas with `signatureScheme`, which adds none. It signs the signing digest with OpenSSL and submits `0x40 || rlp([chain_id, features, []])` with `eth_sendRawTransaction`, then checks that the RPC returns the canonical hash. With `--wait` it also checks:

- the receipt;
- the transaction object: `from` is the sender, and `v`, `r` and `s` are `0x0`;
- that `debug_getRawTransaction` returns the committed bytes.

Omit `--to` to create a contract from `--data`. `--dry-run` prints the submission without sending it. The pool requires a max fee of at least 100 gwei.

An ML-DSA-65 transfer is about 5.4 KB and an SLH-DSA-SHA2-128s transfer about 8 KB, against about 110 bytes for ECDSA. SLH-DSA-SHA2-128s seeds are 48 bytes; ML-DSA-65 seeds are 32.

## Checking the encoding

```bash
monad-scripts/flex-auth/flex-auth-tx.py check
```

This rebuilds the valid vectors in `monad-execution/test/data/monad_type40_flex_vectors.json` from their seeds and compares them byte for byte. Execution generates those vectors the same way, so the tool and execution agree on the encoding.
