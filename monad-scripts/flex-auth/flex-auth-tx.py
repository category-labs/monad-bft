#!/usr/bin/env python3
"""Create flexible authentication test accounts and send their type 0x40 transactions.

A flexible authentication (FLEX_AUTH) account is controlled by an ML-DSA-65 or
SLH-DSA-SHA2-128s key; its address is keccak256(scheme_id || pp)[12:]. This tool
derives keys from seeds with OpenSSL 3.5 or later, its only dependency, and
signs universal transactions (type 0x40) carrying FLEX_AUTH and SENDER for a
test network. Seeds are printed and passed on the command line: test keys only.

Commands:
    account   print the address and public key of a seed, or of a new seed
    send      sign a transfer, call or contract creation and submit it
    check     rebuild execution's flexible authentication vectors and compare

Examples:
    flex-auth-tx.py account --scheme ml-dsa-65 --new
    flex-auth-tx.py send --rpc http://localhost:8080 --scheme ml-dsa-65 \\
        --seed <hex> --to 0x1111111111111111111111111111111111111111 \\
        --value 1000000000000000000 --wait
    flex-auth-tx.py check

Set OPENSSL to an OpenSSL 3.5 or later binary if `openssl` is older.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

MONAD_TX_TYPE = 0x40
VECTORS = (
    Path(__file__).resolve().parents[2]
    / "monad-execution" / "test" / "data" / "monad_type40_flex_vectors.json"
)


@dataclass(frozen=True)
class Scheme:
    scheme_id: int
    algorithm: str
    seed_length: int
    pp_length: int
    signature_length: int


SCHEMES = {
    "ml-dsa-65": Scheme(0x01, "ML-DSA-65", 32, 1952, 3309),
    "slh-dsa-sha2-128s": Scheme(0x02, "SLH-DSA-SHA2-128s", 48, 32, 7856),
}

OPENSSL = os.environ.get("OPENSSL", "openssl")


def openssl(*args: str, data: bytes | None = None) -> bytes:
    return subprocess.run(
        [OPENSSL, *args], input=data, check=True, capture_output=True
    ).stdout


def check_openssl() -> None:
    try:
        version = openssl("version").decode()
    except (OSError, subprocess.CalledProcessError) as error:
        sys.exit(f"cannot run {OPENSSL!r}: {error}")
    match = re.match(r"OpenSSL (\d+)\.(\d+)", version)
    if not match or (int(match[1]), int(match[2])) < (3, 5):
        sys.exit(
            f"needs OpenSSL 3.5 or later, found {version.strip()!r}; "
            "set OPENSSL to its path"
        )


def keccak256(data: bytes) -> bytes:
    return openssl("dgst", "-keccak-256", "-binary", data=data)


# --- RLP and the universal transaction encoding ----------------------------


def rlp_length(length: int, offset: int) -> bytes:
    if length < 56:
        return bytes([offset + length])
    encoded = length.to_bytes((length.bit_length() + 7) // 8, "big")
    return bytes([offset + 55 + len(encoded)]) + encoded


def rlp_bytes(value: bytes) -> bytes:
    if len(value) == 1 and value[0] < 0x80:
        return value
    return rlp_length(len(value), 0x80) + value


def rlp_uint(value: int) -> bytes:
    if value < 0:
        raise ValueError(f"RLP integers are non-negative, not {value}")
    return rlp_bytes(value.to_bytes((value.bit_length() + 7) // 8, "big"))


def rlp_list(items: list[bytes]) -> bytes:
    payload = b"".join(items)
    return rlp_length(len(payload), 0xC0) + payload


def entry(key: int, value: bytes) -> bytes:
    return rlp_list([rlp_uint(key), value])


@dataclass
class Transaction:
    chain_id: int
    nonce: int
    gas: int
    to: bytes  # empty for a contract creation
    value: int
    data: bytes
    max_priority_fee_per_gas: int
    max_fee_per_gas: int
    access_list: list[tuple[bytes, list[bytes]]] | None = None

    def features(self, scheme_id: int, pp: bytes, auth_data: bytes, sender: bytes) -> list[bytes]:
        out = [
            entry(0x01, rlp_uint(self.nonce)),
            entry(0x02, rlp_uint(self.gas)),
            entry(0x03, rlp_list([
                entry(0x08, rlp_bytes(self.to)),
                entry(0x09, rlp_uint(self.value)),
                entry(0x0A, rlp_bytes(self.data)),
            ])),
        ]
        if self.access_list is not None:
            out.append(entry(0x04, rlp_list([
                rlp_list([rlp_bytes(address), rlp_list([rlp_bytes(k) for k in keys])])
                for address, keys in self.access_list
            ])))
        out.append(entry(0x07, rlp_list([
            rlp_uint(self.max_priority_fee_per_gas), rlp_uint(self.max_fee_per_gas)])))
        out.append(entry(0x0B, rlp_list(
            [rlp_uint(scheme_id), rlp_bytes(pp), rlp_bytes(auth_data)])))
        out.append(entry(0x0C, rlp_bytes(sender)))
        return out

    def encode(self, features: list[bytes], submission: bool) -> bytes:
        fields = [rlp_uint(self.chain_id), rlp_list(features)]
        if submission:
            fields.append(rlp_list([]))  # empty auxiliary data at Level 1
        return bytes([MONAD_TX_TYPE]) + rlp_list(fields)


# --- Keys ------------------------------------------------------------------


class Key:
    def __init__(self, workdir: Path, scheme_name: str, seed: str) -> None:
        self.scheme = SCHEMES[scheme_name]
        seed = seed.removeprefix("0x")
        if len(seed) != 2 * self.scheme.seed_length:
            sys.exit(f"{scheme_name} seeds are {self.scheme.seed_length} bytes "
                     f"({2 * self.scheme.seed_length} hex digits)")
        self.workdir = workdir
        self.pem = workdir / f"{scheme_name}.pem"
        # Other local users can read the seed from the process list: test keys only
        openssl("genpkey", "-algorithm", self.scheme.algorithm,
                "-pkeyopt", f"hexseed:{seed}", "-out", str(self.pem))
        der = openssl("pkey", "-in", str(self.pem), "-pubout", "-outform", "DER")
        # The SubjectPublicKeyInfo ends with the raw FIPS 204 or 205 key
        self.pp = der[-self.scheme.pp_length:]
        self.address = keccak256(bytes([self.scheme.scheme_id]) + self.pp)[12:]

    def sign(self, digest: bytes, deterministic: bool) -> bytes:
        """Sign the 32-byte digest in pure mode with an empty context, then verify."""
        message = self.workdir / "digest.bin"
        message.write_bytes(digest)
        options = ["-pkeyopt", "deterministic:1"] if deterministic else []
        signature = openssl("pkeyutl", "-sign", "-rawin", "-inkey", str(self.pem),
                            "-in", str(message), *options)
        assert len(signature) == self.scheme.signature_length
        signature_file = self.workdir / "signature.bin"
        signature_file.write_bytes(signature)
        openssl("pkeyutl", "-verify", "-rawin", "-inkey", str(self.pem),
                "-in", str(message), "-sigfile", str(signature_file))
        return signature

    def sign_transaction(self, tx: Transaction, deterministic: bool = False) -> dict:
        scheme_id = self.scheme.scheme_id
        payload = tx.encode(tx.features(scheme_id, self.pp, b"", self.address), False)
        digest = keccak256(payload)
        final = tx.features(scheme_id, self.pp, self.sign(digest, deterministic), self.address)
        canonical = tx.encode(final, False)
        return {
            "signingHash": digest,
            "canonical": canonical,
            "hash": keccak256(canonical),
            "submission": tx.encode(final, True),
        }


# --- JSON-RPC --------------------------------------------------------------


class Rpc:
    def __init__(self, url: str) -> None:
        self.url = url
        self.next_id = 1

    def __call__(self, method: str, *params):
        body = json.dumps({"jsonrpc": "2.0", "id": self.next_id, "method": method,
                           "params": list(params)}).encode()
        self.next_id += 1
        request = urllib.request.Request(
            self.url, data=body, headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=30) as response:
            reply = json.load(response)
        if "error" in reply:
            error = reply["error"]
            raise RuntimeError(f"{method}: {error.get('code')} {error.get('message')}")
        return reply["result"]


def parse_address(text: str) -> bytes:
    value = bytes.fromhex(text.removeprefix("0x"))
    if len(value) != 20:
        sys.exit(f"not an address: {text}")
    return value


def hex_quantity(value: int) -> str:
    return hex(value)


# --- Commands --------------------------------------------------------------


def command_account(args: argparse.Namespace) -> None:
    scheme = SCHEMES[args.scheme]
    if args.new == (args.seed is not None):
        sys.exit("pass exactly one of --seed and --new")
    seed = secrets.token_hex(scheme.seed_length) if args.new else args.seed
    with tempfile.TemporaryDirectory() as tmp:
        key = Key(Path(tmp), args.scheme, seed)
        print(json.dumps({
            "scheme": args.scheme,
            "schemeId": hex_quantity(scheme.scheme_id),
            "seed": seed.removeprefix("0x"),
            "address": "0x" + key.address.hex(),
            "pp": "0x" + key.pp.hex(),
        }, indent=2))


def command_send(args: argparse.Namespace) -> None:
    rpc = Rpc(args.rpc)
    scheme = SCHEMES[args.scheme]
    with tempfile.TemporaryDirectory() as tmp:
        key = Key(Path(tmp), args.scheme, args.seed)
        sender = "0x" + key.address.hex()
        to = parse_address(args.to) if args.to else b""
        data = bytes.fromhex(args.data.removeprefix("0x"))
        chain_id = args.chain_id if args.chain_id is not None else int(rpc("eth_chainId"), 16)
        nonce = (args.nonce if args.nonce is not None
                 else int(rpc("eth_getTransactionCount", sender, "pending"), 16))
        priority = (args.priority_fee if args.priority_fee is not None
                    else int(rpc("eth_maxPriorityFeePerGas"), 16))
        max_fee = (args.max_fee if args.max_fee is not None
                   else max(2 * int(rpc("eth_gasPrice"), 16), priority))
        if args.gas is not None:
            gas = args.gas
        else:
            call = {"from": sender, "value": hex_quantity(args.value),
                    "input": "0x" + data.hex(), "type": hex_quantity(MONAD_TX_TYPE),
                    "signatureScheme": hex_quantity(scheme.scheme_id),
                    "ppByReference": False,
                    "maxFeePerGas": hex_quantity(max_fee),
                    "maxPriorityFeePerGas": hex_quantity(priority)}
            if to:
                call["to"] = "0x" + to.hex()
            gas = int(rpc("eth_estimateGas", call), 16)
        tx = Transaction(chain_id=chain_id, nonce=nonce, gas=gas, to=to, value=args.value,
                         data=data, max_priority_fee_per_gas=priority, max_fee_per_gas=max_fee)
        signed = key.sign_transaction(tx)
    print(f"sender     {sender}")
    print(f"scheme     {args.scheme} (0x{scheme.scheme_id:02x})")
    print(f"nonce {nonce}, gas {gas}, max fee {max_fee}, priority fee {priority}, chain {chain_id}")
    print(f"hash       0x{signed['hash'].hex()}")
    print(f"size       {len(signed['submission'])} bytes submitted, "
          f"{len(signed['canonical'])} bytes committed")
    if args.dry_run:
        print("0x" + signed["submission"].hex())
        return
    returned = rpc("eth_sendRawTransaction", "0x" + signed["submission"].hex())
    if returned.lower() != "0x" + signed["hash"].hex():
        sys.exit(f"the RPC returned hash {returned}, expected 0x{signed['hash'].hex()}")
    print("submitted")
    if not args.wait:
        return
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        receipt = rpc("eth_getTransactionReceipt", returned)
        # A lagging RPC can serve the receipt before the transaction: wait for both
        tx_object = rpc("eth_getTransactionByHash", returned) if receipt is not None else None
        if receipt is not None and tx_object is not None:
            print(f"included in block {int(receipt['blockNumber'], 16)}, "
                  f"status {receipt['status']}, gas used {int(receipt['gasUsed'], 16)}")
            print(f"from {tx_object['from']}, v {tx_object.get('v')}, "
                  f"r {tx_object.get('r')}, s {tx_object.get('s')}")
            raw = rpc("debug_getRawTransaction", returned)
            if raw.lower() != "0x" + signed["canonical"].hex():
                sys.exit("debug_getRawTransaction differs from the committed bytes")
            print("debug_getRawTransaction returns the committed bytes")
            return
        time.sleep(1)
    sys.exit(f"no receipt after {args.timeout} seconds")


def non_negative_int(text: str) -> int:
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"{text} is negative")
    return value


def command_check(args: argparse.Namespace) -> None:
    """Rebuild the valid vectors, which execution generates the same way, and compare."""
    vectors = json.loads(Path(args.vectors).read_text())
    seeds = {"ml-dsa-65": "11" * 32, "slh-dsa-sha2-128s": "22" * 48}
    recipient = bytes.fromhex("11" * 20)
    call_data = bytes.fromhex("a9059cbb" + "00" * 12 + "11" * 20 + "00" * 31 + "64")
    cases = {
        "transfer": dict(nonce=7, gas=21_000, to=recipient, value=10**18, data=b""),
        "creation": dict(nonce=8, gas=200_000, to=b"", value=0,
                         data=bytes.fromhex("602a60005260206000f3")),
        "access-list": dict(nonce=9, gas=200_000, to=recipient, value=0, data=call_data,
                            access_list=[(bytes.fromhex("22" * 20),
                                          [bytes(32), bytes(31) + b"\x01"])]),
    }
    expected = {vector["name"]: vector for vector in vectors["vectors"]}
    with tempfile.TemporaryDirectory() as tmp:
        for scheme_name, seed in seeds.items():
            key = Key(Path(tmp), scheme_name, seed)
            for case, fields in cases.items():
                name = f"{scheme_name}-{case}"
                tx = Transaction(chain_id=vectors["chainId"], max_priority_fee_per_gas=2 * 10**9,
                                 max_fee_per_gas=50 * 10**9, **fields)
                signed = key.sign_transaction(tx, deterministic=True)
                vector = expected[name]
                for field in ("signingHash", "canonical", "hash", "submission"):
                    if "0x" + signed[field].hex() != vector[field]:
                        sys.exit(f"{name}: {field} differs from {args.vectors}")
                if "0x" + key.address.hex() != vector["sender"]:
                    sys.exit(f"{name}: sender differs")
                print(f"{name}: matches")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0],
                                     formatter_class=argparse.RawDescriptionHelpFormatter,
                                     epilog="\n".join(__doc__.splitlines()[2:]))
    commands = parser.add_subparsers(dest="command", required=True)

    account = commands.add_parser("account", help="print the address of a seed")
    account.add_argument("--scheme", choices=SCHEMES, required=True)
    account.add_argument("--seed", help="hex seed: 32 bytes for ML-DSA-65, 48 for SLH-DSA")
    account.add_argument("--new", action="store_true", help="generate a random seed")
    account.set_defaults(run=command_account)

    send = commands.add_parser("send", help="sign and submit a transaction")
    send.add_argument("--rpc", required=True, help="JSON-RPC URL")
    send.add_argument("--scheme", choices=SCHEMES, required=True)
    send.add_argument("--seed", required=True)
    send.add_argument("--to", help="recipient; omit to create a contract from --data")
    send.add_argument("--value", type=non_negative_int, default=0, help="in wei")
    send.add_argument("--data", default="0x", help="calldata or init code, hex")
    send.add_argument("--gas", type=non_negative_int, help="default: eth_estimateGas with signatureScheme")
    send.add_argument("--nonce", type=non_negative_int, help="default: the pending nonce")
    send.add_argument("--max-fee", type=non_negative_int, help="wei per gas; default: twice eth_gasPrice")
    send.add_argument("--priority-fee", type=non_negative_int,
                      help="wei per gas; default: eth_maxPriorityFeePerGas")
    send.add_argument("--chain-id", type=non_negative_int, help="default: eth_chainId")
    send.add_argument("--dry-run", action="store_true", help="print the submission only")
    send.add_argument("--wait", action="store_true",
                      help="wait for the receipt and check the lookups")
    send.add_argument("--timeout", type=int, default=60, help="seconds to wait")
    send.set_defaults(run=command_send)

    check = commands.add_parser("check", help="compare with execution's vectors")
    check.add_argument("--vectors", default=str(VECTORS))
    check.set_defaults(run=command_check)

    args = parser.parse_args()
    check_openssl()
    args.run(args)


if __name__ == "__main__":
    main()
