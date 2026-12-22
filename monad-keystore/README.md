# monad-keystore

The keystore CLI tool can be used to work with keystore json files for the BLS key and SECP key that are needed to run a validator.

A v1 or v2 keystore holds one secret, for either key. A v3 keystore holds all of a node's secrets: its SECP key, its BLS key and a post-quantum root. `monad-node` takes a v3 keystore with `--identity`, in place of `--secp-identity` and `--bls-identity`, which take only v1 or v2 keystores.

## Moving a node to a v3 keystore

A node can keep using its v1 or v2 keystores with `--secp-identity` and `--bls-identity`. To move it to a v3 keystore:

1. [Merge](#merge-into-v3) the node's SECP and BLS keystores into a v3 keystore. The merge needs the node's registered public keys, and checks the keystores against them.
2. Back up the v3 keystore: it is the only copy of the node's post-quantum root.
3. **Keep the v1 or v2 keystores, and every backup of them.** Releases before v3 keystores take only them, so they are what lets the node roll back to such a release. Protect them as you protect the v3 keystore: they hold the same SECP and BLS secrets.
4. Start `monad-node` with `--identity <v3_keystore_file>` in place of `--secp-identity` and `--bls-identity`.

To roll back to a release before v3 keystores, start it with `--secp-identity` and `--bls-identity` and the original keystores, as before. Keep the v3 keystore, and use it again when the node next upgrades: do not merge again, which would create a different post-quantum root.

## Supported commands

### Create:

```sh
cargo run --release -- create --keystore-path <path_to_keystore_file> --password "<password>"
```

- The `create` command writes a v3 keystore for a new node, with new random 32-byte SECP and BLS IKMs (derived the v2 way) and a random post-quantum root.
- It prints only the public keys. Start `monad-node` with `--identity <path_to_keystore_file>`.
- `create` never overwrites an existing file: it refuses before generating anything.
- Back up the file itself: it is the only copy of the node's post-quantum root.
- Before v3 keystores, `create` wrote a v2 keystore for one key, chosen with `--key-type`. A node created with a v3 keystore that must run a release before v3 keystores can get one: `recover --key-type` each key's secret, and `import` it.

### Recover:

```sh
cargo run --release -- recover --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp] | --all-secrets] [--pq-key-config <path>]
```

- The `recover` command will display the IKM stored in the keystore file (if the password is correct).
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.
- For a v3 keystore, `recover` shows only what is asked for. With `--key-type`, it shows that key's secret, derivation, private key and public key, and nothing of the other key or the post-quantum root. With `--all-secrets`, it shows both secrets and the post-quantum root, from which every post-quantum key of the node is derived, and every public key. With neither, it shows only the public keys: SECP, BLS and those of the node's [post-quantum keys](#post-quantum-keys).
- Pass the same `--pq-key-config` file as the node to see the selected generations and their SHA-256 fingerprints. Without a file, `recover` shows generation 0 for each role. This option requires v3 and conflicts with `--key-type`.

### Import:

```sh
cargo run --release -- import --ikm <ikm> --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp]]
```

- The `import` command will generate a new keystore file with the provided IKM (in hex)
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.
- `import` writes v2 keystores only, so it cannot restore a v3 keystore: the post-quantum root exists only in the v3 file. A node's SECP and BLS keystores from `import` can be merged into a v3 keystore.
- `import` never overwrites an existing file, so it cannot replace a v3 keystore either.
- The IKM must be 32 to 255 bytes, the lengths a v3 keystore can hold, so that every imported keystore can later be merged.

### Inspect:

```sh
cargo run --release -- inspect --keystore-path <path_to_keystore_file>
```

- Shows what a keystore holds without its password. For a v3 keystore that is the scrypt cost and both public keys with their derivations; they are not authenticated until the keystore is decrypted.
- The post-quantum public keys need the password, since the keys are made from the post-quantum root: `recover` shows them.

### Merge into v3:

```sh
cargo run --release -- merge --secp-keystore-path <secp_keystore_file> --bls-keystore-path <bls_keystore_file> --output-path <v3_keystore_file> --password "<password>" --expected-secp-pubkey <node_id> --expected-bls-pubkey <bls_pubkey>
```

- Merges a node's v1 or v2 SECP and BLS keystores into one v3 keystore and adds a random 32-byte post-quantum root. Each secret is kept exactly as it was, so the keys, and so the node ID, are unchanged.
- Both inputs must use the parameters every release of this tool has written (scrypt N = 2^18, r = 8, p = 1; AES-128-CTR) and have the same password, which the new file also uses.
- Each input must hold a secret of 32 to 255 bytes. `create` has always written 32 bytes, but older releases of `import` took an IKM of any length. For a secret outside that range, the merge fails before decrypting anything, naming the key and the secret's length; such a node keeps using its original keystores.
- Nothing in a v1 or v2 keystore says which key it holds, and their checksum does not cover the IV, so swapped or altered keystores can decrypt cleanly to other keys. So `--expected-secp-pubkey` (the node ID) and `--expected-bls-pubkey` are required: the node's registered keys, compressed, in hex, as in the staking contract. The merge fails if either keystore holds a different key.
- The output directory is opened first, so that it can be synced at the end: `merge` needs read permission on it as well as write permission. The new file is then written under a temporary name in that directory, synced, read back and checked, and only then linked to the output path. So an interrupted merge leaves nothing at the output path, though it can leave a `.<name>.<random>.tmp` file, and an existing output file is never overwritten. The new file is readable only by its owner, so run `merge` as the user that runs the node. The originals are not modified.
- A failed merge leaves nothing at the output path, with one exception: if syncing the directory fails after the file is linked into place, the error says that the keystore is installed but its durability is unconfirmed. That file is complete and was checked. Keep it, run `sync`, and check it with `inspect`. Do not merge again at another path: that would create a different post-quantum root. `create` behaves the same way.
- **Back up the v3 file itself.** Its post-quantum root exists nowhere else: `import` writes only single-key keystores, and merging another copy of the originals would create a different root while showing the same SECP and BLS public keys.
- **Keep the original keystores and their backups too**, as securely as the v3 file: a release before v3 keystores takes only them, so they are needed to roll the node back to one. See [Moving a node to a v3 keystore](#moving-a-node-to-a-v3-keystore).
- Start `monad-node` with `--identity <v3_keystore_file>` instead of `--secp-identity` and `--bls-identity`. The node decrypts the v3 keystore once at startup.

## Keystore versions

| Version | Secrets | Created by |
|---------|---------|------------|
| v1 (Legacy) | one: the SECP secret key, or the BLS KeyGen IKM | `monad-keystore` before v0.11.0. Files without a `version` field are read as v1. |
| v2 (Direct IKM) | one: an IKM that the SECP or BLS secret key is derived from | `import`, and `create` before v3 keystores |
| v3 | the SECP secret, the BLS secret and a post-quantum root | `create`, `merge` |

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

## Post-quantum keys

A node started with a v3 keystore makes these keys from its post-quantum root at startup (`src/pq_keys.rs`). No protocol uses them yet. A node started with v1 or v2 keystores has none.

| Role | Algorithm | Default generation | Use |
|------|-----------|------------|-----|
| `node-signing` | ML-DSA-65 (FIPS 204) | 0 | signing on behalf of the node |
| `wireauth` | ML-KEM-768 (FIPS 203) | 0 | keying and authenticating wireauth sessions |

- Each key's seed is derived as above, for the key's scheme, parameter set, role and generation. ML-DSA's is the 32-byte ξ of ML-DSA.KeyGen_internal, and ML-KEM's the 64-byte d || z of ML-KEM.KeyGen_internal, so any implementation of the standards makes the same keys from them.
- ML-DSA signatures are hedged, and a signing domain's prefix is the signature's context string.
- The node ID remains the secp256k1 point. Rotating either post-quantum key leaves the node ID and the other key unchanged.
- Role names never change once released: renaming one would change its key.

### Rotating post-quantum keys

To opt in, start `monad-node` with `--identity <v3-file> --pq-key-config <pq.toml>`. For a password-protected keystore, use `--keystore-password-file <path>` to allow the node to derive new generations online. The file should contain just the UTF-8 password and be readable only by the node user. A trailing newline is fine. The node discards the password and root after derivation. A password passed with `--keystore-password` is available only at startup.

The following file stages wireauth generation 1 while keeping generation 0 active for both roles.

```toml
[node-signing]
active = 0

[wireauth]
active = 0
staged = [1]
```

Both roles and their `active` numbers are required. The optional `staged` and `retained` lists default to empty. A generation may occur only once per role. Keep this file with the node configuration and restrict who can write it. Startup uses the selection on disk, including after a restart.

For each change, replace the complete file atomically and send the configured node `SIGHUP`. Confirm the generations and fingerprints in the node log before proceeding.

1. **Stage** a new generation by adding it to `staged`. The node reopens the keystore for new keys and checks that the secp256k1 key, BLS key and PQ root still match.
2. **Activate** a previously staged generation by changing `active` to `1` and removing `staged = [1]`. To keep the old key during the transition, add `retained = [0]`.
3. **Retire** the old key by removing it from `retained`. The node releases it when existing users finish with the previous selection. The root can still derive it again.

Activation and retirement of loaded keys work with the keystore and password file offline. A failed reload keeps both roles unchanged in memory. Correct the file before restarting. The file controls local key selection only. No network protocol advertises or accepts these credentials yet.
