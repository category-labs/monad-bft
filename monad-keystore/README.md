# monad-keystore

The keystore CLI tool can be used to work with keystore json files for the BLS key and SECP key that are needed to run a validator.

A v1 or v2 keystore holds one secret, for either key. A v3 keystore holds all of a node's secrets: its SECP key, its BLS key and a post-quantum root. `monad-node` takes a v3 keystore with `--identity`, in place of `--secp-identity` and `--bls-identity`, which take only v1 or v2 keystores.

## Supported commands

### Create:

```sh
cargo run --release -- create --keystore-path <path_to_keystore_file> --password "<password>" --key-type [bls|secp]
```

- The `create` command will generate a new random 32 byte IKM that will be encrypted with the password and stored in the keystore file.
- The IKM is used to generate either BLS or SECP key depending on the provided key type. The private key and the public key will be displayed once the key is generated.
- **NOTE: The keystore does not store the type of key that was generated with the IKM. That responsibility is left to the user**
- `create` never overwrites an existing file: it refuses before generating anything.
- Built with the `v3-write` feature, `create` instead writes a v3 keystore with new random SECP and BLS IKMs and a random post-quantum root, and takes no `--key-type`. It prints only the public keys, and refuses to overwrite an existing file. Back up the file itself: see [Merge](#merge-into-v3-disabled-by-default).

### Recover:

```sh
cargo run --release -- recover --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp] | --all-secrets]
```

- The `recover` command will display the IKM stored in the keystore file (if the password is correct).
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.
- For a v3 keystore, `recover` shows only what is asked for. With `--key-type`, it shows that key's secret, derivation, private key and public key, and nothing of the other key or the post-quantum root. With `--all-secrets`, it shows both secrets and the post-quantum root, from which every post-quantum key of the node is derived. With neither, it shows only the public keys.

### Import:

```sh
cargo run --release -- import --ikm <ikm> --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp]]
```

- The `import` command will generate a new keystore file with the provided IKM (in hex)
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.
- `import` writes v2 keystores only, so it cannot restore a v3 keystore: the post-quantum root exists only in the v3 file.
- `import` never overwrites an existing file, so it cannot replace a v3 keystore either.
- The IKM must be 32 to 255 bytes, the lengths a v3 keystore can hold, so that every imported keystore can later be merged.

### Inspect:

```sh
cargo run --release -- inspect --keystore-path <path_to_keystore_file>
```

- Shows what a keystore holds without its password. For a v3 keystore that is the scrypt cost and both public keys with their derivations; they are not authenticated until the keystore is decrypted.

### Merge into v3 (disabled by default):

```sh
cargo run --release --features v3-write -- merge --secp-keystore-path <secp_keystore_file> --bls-keystore-path <bls_keystore_file> --output-path <v3_keystore_file> --password "<password>" [--expected-secp-pubkey <node_id>] [--expected-bls-pubkey <bls_pubkey>]
```

- Only available when built with the `v3-write` feature, as is the library's `Keystore::merge_into_bundle` and `Keystore::create_bundle_json`. Default builds can read v3 keystores but cannot create them, so a node can still be rolled back to a release without v3 support.
- Merges a node's v1 or v2 SECP and BLS keystores into one v3 keystore and adds a random 32-byte post-quantum root. Each secret is kept exactly as it was, so the keys, and so the node ID, are unchanged.
- Both inputs must use the parameters every release of this tool has written (scrypt N = 2^18, r = 8, p = 1; AES-128-CTR) and have the same password, which the new file also uses.
- Each input must hold a secret of 32 to 255 bytes. `create` has always written 32 bytes, but older releases of `import` took an IKM of any length. For a secret outside that range, the merge fails before decrypting anything, naming the key and the secret's length; such a node keeps using its original keystores.
- Nothing in a v1 or v2 keystore says which key it holds. Pass the node's registered keys, compressed, in hex, as `--expected-secp-pubkey` (the node ID) and `--expected-bls-pubkey`: the merge fails if either keystore holds a different key. Without them, check the printed public keys against the registered ones before retiring the original keystores.
- The output directory is opened first, so that it can be synced at the end: `merge` needs read permission on it as well as write permission. The new file is then written under a temporary name in that directory, synced, read back and checked, and only then linked to the output path. So an interrupted merge leaves nothing at the output path, though it can leave a `.<name>.<random>.tmp` file, and an existing output file is never overwritten. The new file is readable only by its owner, so run `merge` as the user that runs the node. The originals are not modified.
- A failed merge leaves nothing at the output path, with one exception: if syncing the directory fails after the file is linked into place, the error says that the keystore is installed but its durability is unconfirmed. That file is complete and was checked. Keep it, run `sync`, and check it with `inspect`. Do not merge again at another path: that would create a different post-quantum root. `create` behaves the same way.
- **The v3 file is the backup.** Back up the file itself, and replace every copy and backup of the original keystores with it. Its post-quantum root exists nowhere else: `import` writes only single-key keystores, and merging another copy of the originals would create a different root while showing the same SECP and BLS public keys.
- Start `monad-node` with `--identity <v3_keystore_file>` instead of `--secp-identity` and `--bls-identity`. The node decrypts the v3 keystore once at startup. Once a node uses a v3 keystore, it cannot be rolled back to a release without v3 support.

## Keystore versions

| Version | Secrets | Created by |
|---------|---------|------------|
| v1 (Legacy) | one: the SECP secret key, or the BLS KeyGen IKM | `monad-keystore` before v0.11.0. Files without a `version` field are read as v1. |
| v2 (Direct IKM) | one: an IKM that the SECP or BLS secret key is derived from | `create`, `import` |
| v3 | the SECP secret, the BLS secret and a post-quantum root | `merge`, and `create` with the `v3-write` feature |

Each random value that this tool writes in the clear is SHA-256 of 32 fresh random bytes: the scrypt salt of every version, and the AES-128-CTR IV of v1 and v2 (its first 16 bytes). So no file shows raw output of the generator that made its secrets.

A v3 keystore looks like this:

```json
{
  "version": 3,
  "scrypt_log_n": 18,
  "salt": "<32 bytes>",
  "secp256k1": { "derivation": "v1", "pubkey": "<33 bytes, compressed>" },
  "bls12_381": { "derivation": "v1", "pubkey": "<48 bytes, compressed G1>" },
  "ciphertext": "<16-byte SIV tag || encrypted payload>"
}
```

- Each `derivation` says how its secret becomes a key, the same way as in a v1 or v2 keystore.
- The payload is `len(SECP secret) || SECP secret || len(BLS secret) || BLS secret || post-quantum root`, where each length is one byte. The SECP and BLS secrets are 32 to 255 bytes, exactly as the v1 or v2 keystores they came from held them. The post-quantum root is 32 bytes.
- The key is scrypt(password, salt, N = 2^`scrypt_log_n`, r = 8, p = 1, dkLen = 64), with `scrypt_log_n` from 10 to 20, and the payload is encrypted with AES-256-SIV (RFC 5297).
- The salt is SHA-256 of 32 fresh random bytes, so that the file shows no raw output of the generator that made the secrets.
- Every value other than the ciphertext is associated data, so a changed value makes decryption fail. The associated data is the parsed values, in a fixed order, not the JSON text, so reformatting the file is harmless.
- After decrypting, the secrets must give the public keys in the file.
- No post-quantum key is made from the root directly. Each one has its own seed: HKDF-SHA256 with the root as IKM, no salt, and as info `monad-keystore/pq-key/v1` followed by the key's algorithm, parameter set, role and generation and the seed's length (`PqKeyId` in `src/bundle.rs`). The password, salt and keystore format are not part of it, so re-encrypting the keystore never changes a key.

## Disclaimer

This tool is currently unaudited, do not use in production.