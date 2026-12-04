# monad-keystore

The keystore CLI tool can be used to work with keystore json files for the BLS key and SECP key that are needed to run a validator.

## Supported commands

### Create:

```sh
cargo run --release -- create --keystore-path <path_to_keystore_file> --password "<password>" --key-type [bls|secp]
```

- The `create` command will generate a new random 32 byte IKM that will be encrypted with the password and stored in the keystore file.
- The IKM is used to generate either BLS or SECP key depending on the provided key type. The private key and the public key will be displayed once the key is generated.
- **NOTE: The keystore does not store the type of key that was generated with the IKM. That responsibility is left to the user**

### Recover:

```sh
cargo run --release -- recover --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp]]
```

- The `recover` command will display the IKM stored in the keystore file (if the password is correct). For a v3 keystore it displays the secret key and the post-quantum seed separately.
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.

### Import:

```sh
cargo run --release -- import --ikm <ikm> --keystore-path <path_to_keystore_file> --password "<password>" [--key-type [bls|secp]]
```

- The `import` command will generate a new keystore file with the provided IKM (in hex)
- Since the keystore does not store the key type, providing the key type as a parameter will also display the corresponding private and public key.

### Upgrade to v3 (disabled by default):

```sh
cargo run --release --features pq-seed-upgrade -- upgrade-pq-seed --keystore-path <v1_keystore_file> --output-path <v3_keystore_file> --password "<password>"
```

- Only available when built with the `pq-seed-upgrade` feature. Default builds can read v3 keystores but cannot create them, so a node can still be rolled back to a release without v3 support.
- Adds a random 32-byte post-quantum seed to a v1 keystore. The secret key, and so the node ID, is unchanged.
- Writes a new file with the same password and the input's file permissions. The original is not modified, and an existing output file is never overwritten. Only v1 keystores can be upgraded.
- **The seed is random.** Upgrade once, then replace every copy and backup of the v1 keystore with the new file. Upgrading another copy of the same v1 keystore creates a second, different seed for the same identity.
- Once a node uses a v3 keystore, it cannot be rolled back to a release without v3 support.

## Keystore versions

| Version | Secret | Created by |
|---------|--------|------------|
| v1 (Legacy) | the secret key itself | `monad-keystore` before v0.11.0. Files without a `version` field are read as v1. |
| v2 (Direct IKM) | an IKM that the secret key is derived from | `create`, `import` |
| v3 (Legacy with PQ seed) | a v1 secret key followed by a random 32-byte post-quantum seed | `upgrade-pq-seed` only |

The v3 checksum also covers the version, so a v3 file relabeled as v1 or v2 (or the reverse) fails to load instead of producing a different key.

### Disclaimer

This tool is currently unaudited, do not use in production.