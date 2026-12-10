//! Differential tests: the Rust implementation against the Lean executable model
//! (`lean/QuasiModel.lean`, protocol documented there).
//!
//! The model binary is `QUASI_LEAN_MODEL`, default `lean/.lake/build/bin/quasi-model` in this crate.
//! These tests are `#[ignore]`d so plain `cargo test` does not need the model; `scripts/gate.sh`
//! runs them with `--include-ignored`, and a missing model then panics.

use std::{
    env,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};

use monad_pq_quasi::{
    assignment::{Construction, Layout},
    gf256::Gf256,
    hash::{Digest, KeyId, Tweak, iter, testing::ToyHash},
    qots::{exposures, qots_pk, qots_sign, qots_verify},
    quasi::{QShare, q_combine, q_share_sign, q_share_verify, q_verify},
    rs,
};
use rand::{Rng, RngCore, SeedableRng, seq::SliceRandom};
use rand_chacha::ChaCha8Rng;
use serde_json::{Value, json};

struct Model {
    child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Model {
    fn spawn(path: &str) -> Model {
        let mut child = Command::new(path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|e| panic!("cannot start {path}: {e}"));
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Model {
            child,
            stdin,
            stdout,
        }
    }

    /// Send one request line, return the `ok` payload of the response line.
    fn ask(&mut self, req: Value) -> Value {
        writeln!(self.stdin, "{req}").unwrap();
        self.stdin.flush().unwrap();
        let mut line = String::new();
        let read = self.stdout.read_line(&mut line).unwrap();
        assert!(read > 0, "model exited");
        let mut resp: Value = serde_json::from_str(&line).unwrap();
        if let Some(err) = resp.get("err") {
            let req = req.to_string();
            panic!(
                "model error {err} for request {}",
                &req[..req.len().min(300)]
            );
        }
        resp["ok"].take()
    }
}

impl Drop for Model {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

fn model_path() -> PathBuf {
    env::var_os("QUASI_LEAN_MODEL")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("lean/.lake/build/bin/quasi-model")
        })
}

/// Each test runs its own model process, so the tests run in parallel.
fn with_model(f: impl FnOnce(&mut Model)) {
    let path = model_path();
    if !path.exists() {
        panic!(
            "Lean model {} is missing: run `lake build quasi-model` in lean/ (see scripts/gate.sh)",
            path.display()
        );
    }
    f(&mut Model::spawn(path.to_str().unwrap()));
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

fn digests_json(ds: &[Digest]) -> Value {
    Value::Array(ds.iter().map(|d| json!(hex(d))).collect())
}

fn parse_digests(v: &Value) -> Vec<Digest> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|s| unhex(s.as_str().unwrap()).try_into().unwrap())
        .collect()
}

fn shares_json(shares: &[QShare]) -> Value {
    Value::Array(
        shares
            .iter()
            .map(|s| json!({"party": s.party, "sig": digests_json(&s.sig)}))
            .collect(),
    )
}

fn parse_shares(v: &Value) -> Vec<QShare> {
    v.as_array()
        .unwrap()
        .iter()
        .map(|s| QShare {
            party: s["party"].as_u64().unwrap() as usize,
            sig: parse_digests(&s["sig"]),
        })
        .collect()
}

fn pks_json(pks: &[Vec<Digest>]) -> Value {
    Value::Array(pks.iter().map(|p| digests_json(p)).collect())
}

fn rand_digest(rng: &mut ChaCha8Rng) -> Digest {
    let mut d = [0u8; 32];
    rng.fill_bytes(&mut d);
    d
}

fn rand_bytes(rng: &mut ChaCha8Rng, len: usize) -> Vec<u8> {
    let mut v = vec![0u8; len];
    rng.fill_bytes(&mut v);
    v
}

fn flip_digest_byte(rng: &mut ChaCha8Rng, d: &mut Digest) {
    d[rng.gen_range(0..32)] ^= 1 << rng.gen_range(0..8);
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Striped,
    Cohort,
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Striped => "striped",
            Kind::Cohort => "cohort",
        }
    }

    fn layout(self, n: usize, m: usize) -> Option<Layout> {
        match self {
            Kind::Striped => Layout::striped(n, m),
            Kind::Cohort => Layout::cohort(n, m),
        }
    }
}

/// Valid (kind, n, m) configurations the protocol tests run on.
fn configs() -> Vec<(Kind, usize, usize)> {
    let mut v = vec![];
    for n in [4, 5, 7, 10, 31, 70, 93] {
        v.push((Kind::Striped, n, 32));
    }
    for n in [94, 186, 187, 200, 256] {
        v.push((Kind::Striped, n, 32));
        v.push((Kind::Cohort, n, 32));
    }
    v.extend([
        (Kind::Striped, 10, 1),
        (Kind::Striped, 7, 33),
        (Kind::Cohort, 256, 2),
        (Kind::Cohort, 94, 2),
        (Kind::Cohort, 284, 32),
        (Kind::Cohort, 1000, 32),
    ]);
    v
}

fn req_layout(op: &str, kind: Kind, n: usize, m: usize) -> Value {
    json!({"op": op, "kind": kind.name(), "n": n, "m": m})
}

/// Compare the layouts of both sides; `parties` must be below `n` (Rust has no coordinates beyond).
fn check_layout(model: &mut Model, kind: Kind, n: usize, m: usize, parties: Vec<usize>) {
    let mut req = req_layout("layout", kind, n, m);
    req["parties"] = json!(parties);
    let resp = model.ask(req);
    let ctx = format!("{kind:?} n={n} m={m}");
    let Some(l) = kind.layout(n, m) else {
        assert!(resp.is_null(), "{ctx}: Lean has a layout, Rust has none");
        return;
    };
    assert!(!resp.is_null(), "{ctx}: Rust has a layout, Lean has none");
    for (field, val) in [("n", l.n()), ("m", l.m()), ("f", l.f()), ("d", l.d())] {
        assert_eq!(
            resp[field].as_u64().unwrap() as usize,
            val,
            "{ctx}: {field}"
        );
    }
    match l.construction() {
        Construction::Cohort { k } => {
            assert_eq!(resp["k"].as_u64().unwrap() as usize, *k, "{ctx}")
        }
        Construction::Striped => assert!(resp["k"].is_null(), "{ctx}: k"),
    }
    let blocks: Vec<Vec<usize>> = l
        .blocks()
        .iter()
        .map(|b| vec![b.off, b.k, b.len, b.base])
        .collect();
    assert_eq!(resp["blocks"], json!(blocks), "{ctx}: blocks");
    let coords: Vec<Vec<usize>> = parties.iter().map(|&i| l.coords(i)).collect();
    assert_eq!(resp["coords"], json!(coords), "{ctx}: coords");
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn gf256_tables_match() {
    with_model(|model| {
        let resp = model.ask(json!({"op": "gf_tables"}));
        let add = unhex(resp["add"].as_str().unwrap());
        let mul = unhex(resp["mul"].as_str().unwrap());
        assert_eq!((add.len(), mul.len()), (65536, 65536));
        for a in 0..=255u8 {
            for b in 0..=255u8 {
                let i = a as usize * 256 + b as usize;
                assert_eq!(add[i], (Gf256(a) + Gf256(b)).0, "add {a} {b}");
                assert_eq!(mul[i], (Gf256(a) * Gf256(b)).0, "mul {a} {b}");
            }
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn encode_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(1);
        for case in 0..150 {
            let k = rng.gen_range(0..=40);
            // Lean `points` wraps mod 256, so lengths above 256 are mirrored too.
            let len = match case {
                0 => 0,
                1 => 256,
                2 => 300,
                _ => rng.gen_range(0..=256),
            };
            let msg = rand_bytes(&mut rng, k);
            let resp = model.ask(json!({"op": "encode", "msg": hex(&msg), "len": len}));
            let coeffs: Vec<Gf256> = msg.iter().map(|&b| Gf256(b)).collect();
            let rust: Vec<u8> = rs::encode(&coeffs, len).iter().map(|g| g.0).collect();
            assert_eq!(resp.as_str().unwrap(), hex(&rust), "k={k} len={len}");
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn layouts_match() {
    with_model(|model| {
        for (kind, n, m) in configs() {
            check_layout(model, kind, n, m, (0..n).collect());
        }
        // Rejected parameters.
        for (kind, n, m) in [
            (Kind::Cohort, 93, 32),
            (Kind::Cohort, 4, 32),
            (Kind::Cohort, 200, 0),
            (Kind::Cohort, 200, 1),
            (Kind::Cohort, 256, 100),
            (Kind::Cohort, 0, 2),
            (Kind::Striped, 3, 8),
            (Kind::Striped, 0, 8),
            (Kind::Striped, 257, 8),
            (Kind::Striped, 10, 0),
        ] {
            assert!(
                kind.layout(n, m).is_none(),
                "{kind:?} {n} {m} should be None"
            );
            check_layout(model, kind, n, m, vec![0, 1]);
        }
        // Wide sweep over the whole parameter range.
        for kind in [Kind::Striped, Kind::Cohort] {
            for n in 0..=300usize {
                for m in [0, 1, 2, 3, 8, 32, 33, 100, 300] {
                    let last = n.saturating_sub(1);
                    check_layout(model, kind, n, m, vec![0, n / 3, n / 2, last]);
                }
            }
            // Large n: only cohort layouts exist, and K = ⌊n/(3(m-1)+1)⌋ grows with n.
            for n in [500, 1000, 2000] {
                for m in [0, 1, 2, 3, 8, 32, 33, 48, 100, 300] {
                    check_layout(model, kind, n, m, vec![0, 1, n / 3, n / 2, n - 1]);
                }
            }
        }
        for (n, m) in [(284, 32), (1000, 32), (2000, 32)] {
            assert!(Layout::cohort(n, m).is_some(), "cohort {n} {m} exists");
            check_layout(model, Kind::Cohort, n, m, (0..n).collect());
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn words_match() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(2);
        for (kind, n, m) in configs() {
            let l = kind.layout(n, m).unwrap();
            // Exact length, too short (drop/take clamp) and too long.
            for len in [m, m.saturating_sub(1), m / 2, m + 3, 0] {
                let msg = rand_bytes(&mut rng, len);
                let mut req = req_layout("word", kind, n, m);
                req["msg"] = json!(hex(&msg));
                let resp = model.ask(req);
                let stmt: Vec<u8> = l.encode_statement(&msg).iter().map(|g| g.0).collect();
                assert_eq!(
                    resp["stmt"].as_str().unwrap(),
                    hex(&stmt),
                    "{kind:?} {n} {m}"
                );
                let words = resp["words"].as_array().unwrap();
                assert_eq!(words.len(), n);
                for (i, w) in words.iter().enumerate() {
                    let rust = l.word(&msg, i);
                    assert_eq!(
                        w.as_str().unwrap(),
                        hex(&rust),
                        "{kind:?} {n} {m} party {i}"
                    );
                }
            }
        }
    });
}

fn big_keys() -> [KeyId; 8] {
    let k = |party, ctx| KeyId { party, ctx };
    [
        k(0, 0),
        k(255, 1 << 40),
        k(256, 65_535),
        k(65_536 + 7, 65_536),
        k(1 << 32, (1 << 63) + 1),
        k((1 << 40) + 5, 1 << 40),
        k(u64::MAX, u64::MAX),
        k(3, 1_000_003),
    ]
}

fn qots_request(op: &str, key: KeyId, extra: Value) -> Value {
    let mut req = json!({"op": op, "party": key.party, "ctx": key.ctx});
    for (f, v) in extra.as_object().unwrap() {
        req[f] = v.clone();
    }
    req
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qots_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(3);
        let h = ToyHash;
        let bigs = big_keys();
        for d in [0usize, 1, 2, 3, 5, 16] {
            for case in 0..12 {
                // Cases 0..8 use wide tweak fields (parties above 255, ctx 2^40, ...).
                let k = match bigs.get(case) {
                    Some(&k) => k,
                    None => KeyId {
                        party: rng.gen_range(0..1000u64),
                        ctx: rng.gen_range(0..1_000_000u64),
                    },
                };
                let sk: Vec<Digest> = (0..=d).map(|_| rand_digest(&mut rng)).collect();
                let word = match case % 4 {
                    0 => vec![0u8; d],
                    1 => vec![255u8; d],
                    2 => (0..d).map(|_| rng.gen_range(250..=255u8)).collect(),
                    _ => rand_bytes(&mut rng, d),
                };

                let pk = qots_pk(&h, k, &sk).unwrap();
                let resp = model.ask(qots_request("qots_pk", k, json!({"sk": digests_json(&sk)})));
                assert_eq!(parse_digests(&resp), pk, "pk d={d}");

                let sig = qots_sign(&h, k, &sk, &word).unwrap();
                let resp = model.ask(qots_request(
                    "qots_sign",
                    k,
                    json!({"sk": digests_json(&sk), "word": hex(&word)}),
                ));
                assert_eq!(parse_digests(&resp), sig, "sign d={d}");

                check_qots_verify_variants(model, &mut rng, k, &sk, &pk, &word, &sig, case % 4);
            }
        }
    });
}

/// One chain-length-4080 key (`d = 16`) already reaches 12-bit steps; `d = 260` reaches 17 bits.
#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qots_large_d_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(31);
        let h = ToyHash;
        let d = 260;
        // The Lean toy hash costs about 80 µs a step, so a single key is checked.
        for k in [big_keys()[4]] {
            let sk: Vec<Digest> = (0..=d).map(|_| rand_digest(&mut rng)).collect();
            let word: Vec<u8> = (0..d).map(|_| rng.gen_range(0..=1u8)).collect();
            let pk = qots_pk(&h, k, &sk).unwrap();
            let resp = model.ask(qots_request("qots_pk", k, json!({"sk": digests_json(&sk)})));
            assert_eq!(parse_digests(&resp), pk, "pk");
            let sig = qots_sign(&h, k, &sk, &word).unwrap();
            let resp = model.ask(qots_request(
                "qots_sign",
                k,
                json!({"sk": digests_json(&sk), "word": hex(&word)}),
            ));
            assert_eq!(parse_digests(&resp), sig, "sign");
            assert!(exposures(&word).iter().any(|&e| e > u16::MAX as u64));
            for (name, ctx) in [("honest", k.ctx), ("other ctx", k.ctx ^ 1)] {
                let req = json!({
                    "op": "qots_verify", "party": k.party, "ctx": ctx,
                    "pk": digests_json(&pk), "word": hex(&word), "sig": digests_json(&sig),
                });
                let lean = model.ask(req).as_bool().unwrap();
                let rust = qots_verify(&h, KeyId { ctx, ..k }, &pk, &word, &sig);
                assert_eq!((lean, rust), (ctx == k.ctx, ctx == k.ctx), "verify {name}");
            }
        }
    });
}

#[allow(clippy::too_many_arguments)]
fn check_qots_verify_variants(
    model: &mut Model,
    rng: &mut ChaCha8Rng,
    k: KeyId,
    sk: &[Digest],
    pk: &[Digest],
    word: &[u8],
    sig: &[Digest],
    case: usize,
) {
    let h = ToyHash;
    let d = word.len();
    // (name, key, pk, word, sig, expected)
    type Variant = (
        &'static str,
        KeyId,
        Vec<Digest>,
        Vec<u8>,
        Vec<Digest>,
        Option<bool>,
    );
    let mut variants: Vec<Variant> = vec![(
        "honest",
        k,
        pk.to_vec(),
        word.to_vec(),
        sig.to_vec(),
        Some(true),
    )];
    if case == 2 && d > 0 {
        let mut bad = sig.to_vec();
        let j = rng.gen_range(0..d);
        flip_digest_byte(rng, &mut bad[j]);
        variants.push((
            "flipped high-word sig",
            k,
            pk.to_vec(),
            word.to_vec(),
            bad,
            Some(false),
        ));
    }
    let mut bad = sig.to_vec();
    let flip_at = rng.gen_range(0..=d);
    flip_digest_byte(rng, &mut bad[flip_at]);
    variants.push((
        "flipped sig",
        k,
        pk.to_vec(),
        word.to_vec(),
        bad,
        Some(false),
    ));
    let mut bad = sig.to_vec();
    bad[flip_at] = rand_digest(rng);
    variants.push((
        "random sig",
        k,
        pk.to_vec(),
        word.to_vec(),
        bad,
        Some(false),
    ));
    // With d = 0 the only chain has length 0, so the key is not hashed at all.
    let rekeyed = (d > 0).then_some(false);
    let mut other_key = k;
    other_key.party = other_key.party.wrapping_add(1);
    variants.push((
        "other party",
        other_key,
        pk.to_vec(),
        word.to_vec(),
        sig.to_vec(),
        rekeyed,
    ));
    other_key = k;
    other_key.ctx = other_key.ctx.wrapping_add(1);
    variants.push((
        "other ctx",
        other_key,
        pk.to_vec(),
        word.to_vec(),
        sig.to_vec(),
        rekeyed,
    ));
    variants.push((
        "short sig",
        k,
        pk.to_vec(),
        word.to_vec(),
        sig[..d].to_vec(),
        Some(false),
    ));
    let mut long_sig = sig.to_vec();
    long_sig.push(rand_digest(rng));
    variants.push((
        "long sig",
        k,
        pk.to_vec(),
        word.to_vec(),
        long_sig,
        Some(false),
    ));
    variants.push((
        "short pk",
        k,
        pk[..d].to_vec(),
        word.to_vec(),
        sig.to_vec(),
        Some(false),
    ));
    let mut long_word = word.to_vec();
    long_word.push(rng.gen_range(0..=255));
    variants.push((
        "long word",
        k,
        pk.to_vec(),
        long_word,
        sig.to_vec(),
        Some(false),
    ));
    if d > 0 {
        let mut w2 = word.to_vec();
        let j = rng.gen_range(0..d);
        w2[j] = w2[j].wrapping_add(rng.gen_range(1..=255));
        variants.push((
            "other word",
            k,
            pk.to_vec(),
            w2.clone(),
            sig.to_vec(),
            Some(false),
        ));
        // Signature on w2 checked against the claim for `word`.
        let sig2 = qots_sign(&h, k, sk, &w2).unwrap();
        variants.push((
            "swapped sig",
            k,
            pk.to_vec(),
            word.to_vec(),
            sig2,
            Some(false),
        ));
    }

    for (name, vk, vpk, vword, vsig, expect) in variants {
        let req = json!({
            "op": "qots_verify", "party": vk.party, "ctx": vk.ctx,
            "pk": digests_json(&vpk), "word": hex(&vword), "sig": digests_json(&vsig),
        });
        let lean = model.ask(req).as_bool().unwrap();
        let rust = qots_verify(&h, vk, &vpk, &vword, &vsig);
        assert_eq!(lean, rust, "verify {name} d={d}");
        if let Some(e) = expect {
            assert_eq!(rust, e, "verify {name} d={d}");
        }
    }
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qots_wrong_length_keys_are_rejected_by_both() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(32);
        let h = ToyHash;
        let k = KeyId { party: 9, ctx: 99 };
        for d in 0..4usize {
            let word = rand_bytes(&mut rng, d);
            for len in [0, 1, d, d + 2, d + 5] {
                let sk: Vec<Digest> = (0..len).map(|_| rand_digest(&mut rng)).collect();
                let resp = model.ask(qots_request("qots_pk", k, json!({"sk": digests_json(&sk)})));
                match qots_pk(&h, k, &sk) {
                    None => assert!(resp.is_null(), "pk len={len}: Lean accepts"),
                    Some(pk) => assert_eq!(parse_digests(&resp), pk, "pk len={len}"),
                }
                let resp = model.ask(qots_request(
                    "qots_sign",
                    k,
                    json!({"sk": digests_json(&sk), "word": hex(&word)}),
                ));
                match qots_sign(&h, k, &sk, &word) {
                    None => {
                        assert!(len != d + 1, "right length rejected");
                        assert!(resp.is_null(), "sign d={d} len={len}: Lean accepts");
                    }
                    Some(sig) => {
                        assert_eq!(len, d + 1);
                        assert_eq!(parse_digests(&resp), sig, "sign d={d}");
                    }
                }
            }
        }
    });
}

/// Keys and honest shares of every party for one random message.
struct Net {
    kind: Kind,
    layout: Layout,
    ctx: u64,
    msg: Vec<u8>,
    sks: Vec<Vec<Digest>>,
    pks: Vec<Vec<Digest>>,
    shares: Vec<QShare>,
}

impl Net {
    fn build(rng: &mut ChaCha8Rng, kind: Kind, n: usize, m: usize) -> Net {
        let layout = kind.layout(n, m).unwrap();
        // Large contexts are exercised too: the toy hash sees every byte of the tweak.
        let ctx = if rng.gen_bool(0.3) {
            (1 << 40) + rng.gen_range(0..1000u64)
        } else {
            rng.gen_range(0..1_000_000u64)
        };
        let msg = rand_bytes(rng, m);
        let sks: Vec<Vec<Digest>> = (0..n)
            .map(|_| (0..=layout.d()).map(|_| rand_digest(rng)).collect())
            .collect();
        let pks = sks
            .iter()
            .enumerate()
            .map(|(i, sk)| {
                let key = KeyId {
                    party: i as u64,
                    ctx,
                };
                qots_pk(&ToyHash, key, sk).unwrap()
            })
            .collect();
        let shares = (0..n)
            .map(|i| q_share_sign(&ToyHash, ctx, &layout, &sks[i], i, &msg).unwrap())
            .collect();
        Net {
            kind,
            layout,
            ctx,
            msg,
            sks,
            pks,
            shares,
        }
    }

    /// The Lean toy hash costs about 80 µs a step; big quorums get a reduced set of requests.
    fn heavy(&self) -> bool {
        self.layout.quorum() * (self.layout.d() + 1) > 80
    }

    /// The largest quorum (n = 1000): only the core requests, one case each.
    fn huge(&self) -> bool {
        self.layout.quorum() * (self.layout.d() + 1) > 600
    }

    fn tag(&self, name: &str) -> String {
        format!(
            "{:?} n={} m={} {name}",
            self.kind,
            self.layout.n(),
            self.layout.m()
        )
    }

    /// Compare the Rust and Lean `qVerify` verdicts and pin the value.
    #[allow(clippy::too_many_arguments)]
    fn check(
        &self,
        model: &mut Model,
        name: &str,
        ctx: u64,
        msg: &[u8],
        pks: &[Vec<Digest>],
        att: &[QShare],
        expect: bool,
    ) {
        let l = &self.layout;
        let mut req = req_layout("qverify", self.kind, l.n(), l.m());
        req["ctx"] = json!(ctx);
        req["msg"] = json!(hex(msg));
        req["pks"] = pks_json(pks);
        req["att"] = shares_json(att);
        let lean = model.ask(req).as_bool().unwrap();
        let rust = q_verify(&ToyHash, ctx, l, pks, msg, att);
        let tag = self.tag(name);
        assert_eq!(lean, rust, "{tag}: Lean and Rust disagree");
        assert_eq!(rust, expect, "{tag}: unexpected verdict");
    }

    /// Compare Rust and Lean `qCombine`; returns the result.
    fn combine(
        &self,
        model: &mut Model,
        name: &str,
        pks: &[Vec<Digest>],
        msg: &[u8],
        shares: &[QShare],
    ) -> Option<Vec<QShare>> {
        let l = &self.layout;
        let mut req = req_layout("qcombine", self.kind, l.n(), l.m());
        req["ctx"] = json!(self.ctx);
        req["msg"] = json!(hex(msg));
        req["pks"] = pks_json(pks);
        req["shares"] = shares_json(shares);
        let lean = model.ask(req);
        let rust = q_combine(&ToyHash, self.ctx, l, pks, msg, shares);
        let tag = self.tag(name);
        match &rust {
            None => assert!(lean.is_null(), "{tag}: Lean combined, Rust did not"),
            Some(kept) => assert_eq!(&parse_shares(&lean), kept, "{tag}: combined"),
        }
        rust
    }
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qshare_verify_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(7);
        for (kind, n, m) in configs() {
            let net = Net::build(&mut rng, kind, n, m);
            let l = &net.layout;
            let mut ids: Vec<usize> = (0..n).collect();
            ids.shuffle(&mut rng);
            for &i in ids.iter().take(if l.d() > 3 { 1 } else { 3 }) {
                let share = &net.shares[i];
                let other = (i + 1) % n;
                let mut bad_msg = net.msg.clone();
                bad_msg[rng.gen_range(0..m)] ^= 1 << rng.gen_range(0..8);
                let mut flipped = share.clone();
                let at = rng.gen_range(0..=l.d());
                flip_digest_byte(&mut rng, &mut flipped.sig[at]);
                let mut short = share.clone();
                short.sig.pop();
                let mut relabeled = share.clone();
                relabeled.party = other;
                let mut beyond = net.shares[0].clone();
                beyond.party = n;
                let (truncated, mut extended) = (net.msg[..m - 1].to_vec(), net.msg.clone());
                extended.push(0);
                // (name, ctx, msg, pk, share, expected; `None` = only compare)
                let (msg, empty): (&[u8], &[Digest]) = (&net.msg, &[]);
                let (pk, other_pk) = (net.pks[i].as_slice(), net.pks[other].as_slice());
                let cases: Vec<(&str, u64, &[u8], &[Digest], &QShare, Option<bool>)> = vec![
                    ("honest", net.ctx, msg, pk, share, Some(true)),
                    ("other ctx", net.ctx + 1, msg, pk, share, Some(false)),
                    ("other msg", net.ctx, &bad_msg, pk, share, None),
                    ("flipped sig", net.ctx, msg, pk, &flipped, Some(false)),
                    ("short sig", net.ctx, msg, pk, &short, Some(false)),
                    ("empty pk", net.ctx, msg, empty, share, Some(false)),
                    ("other pk", net.ctx, msg, other_pk, share, Some(false)),
                    ("relabeled", net.ctx, msg, other_pk, &relabeled, Some(false)),
                    ("party n", net.ctx, msg, pk, &beyond, Some(false)),
                    ("msg too short", net.ctx, &truncated, pk, share, Some(false)),
                    ("msg too long", net.ctx, &extended, pk, share, Some(false)),
                    ("msg empty", net.ctx, &[], pk, share, Some(false)),
                ];
                for (name, ctx, msg, pk, s, expect) in cases {
                    let mut req = req_layout("qshare_verify", kind, n, m);
                    req["ctx"] = json!(ctx);
                    req["msg"] = json!(hex(msg));
                    req["pk"] = digests_json(pk);
                    req["party"] = json!(s.party);
                    req["sig"] = digests_json(&s.sig);
                    let lean = model.ask(req).as_bool().unwrap();
                    let rust = q_share_verify(&ToyHash, ctx, l, pk, msg, s);
                    let tag = net.tag(name);
                    assert_eq!(lean, rust, "{tag}: Lean and Rust disagree");
                    if let Some(e) = expect {
                        assert_eq!(rust, e, "{tag}: unexpected verdict");
                    }
                }
            }
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qcombine_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(4);
        for (kind, n, m) in configs() {
            let net = Net::build(&mut rng, kind, n, m);
            let l = &net.layout;
            let q = l.quorum();
            let garbage = |rng: &mut ChaCha8Rng, party: usize| QShare {
                party,
                sig: (0..=l.d()).map(|_| rand_digest(rng)).collect(),
            };
            let case_count = if net.huge() {
                1
            } else if net.heavy() {
                2
            } else {
                10
            };
            for case in 0..case_count {
                // Distinct honest signers around the quorum size.
                let distinct = [q, q - 1, q + 1, n, 0][case % 5].min(n);
                let mut parties: Vec<usize> = (0..n).collect();
                parties.shuffle(&mut rng);
                parties.truncate(distinct);
                let mut shares: Vec<QShare> =
                    parties.iter().map(|&i| net.shares[i].clone()).collect();
                // Duplicates of valid shares, out-of-range parties and shares of the wrong length.
                let dups = if net.heavy() { 3 } else { distinct };
                for _ in 0..rng.gen_range(0..=dups) {
                    shares.push(shares[rng.gen_range(0..distinct.max(1))].clone());
                }
                for _ in 0..rng.gen_range(0..4) {
                    let party = rng.gen_range(n..n + 4);
                    shares.push(garbage(&mut rng, party));
                }
                shares.push(QShare {
                    party: rng.gen_range(0..n),
                    sig: vec![],
                });
                shares.shuffle(&mut rng);
                // Invalid shares of low parties first: they must not block a valid quorum, even
                // when they carry the party index of a valid share.
                let low: Vec<QShare> = (0..rng.gen_range(1..=5.min(n)))
                    .map(|p| garbage(&mut rng, p))
                    .collect();
                shares.splice(0..0, low);

                let tag = format!("case {case} distinct={distinct}");
                let kept = net.combine(model, &tag, &net.pks, &net.msg, &shares);
                match kept {
                    None => assert!(distinct < q, "{tag}: a valid quorum was not combined"),
                    Some(kept) => {
                        assert!(distinct >= q, "{tag}");
                        let mut expect = parties.clone();
                        expect.sort();
                        expect.truncate(q);
                        let got: Vec<usize> = kept.iter().map(|s| s.party).collect();
                        assert_eq!(got, expect, "{tag}: lowest valid parties");
                        assert_eq!(
                            kept,
                            expect
                                .iter()
                                .map(|&i| net.shares[i].clone())
                                .collect::<Vec<_>>()
                        );
                        net.check(model, "combined", net.ctx, &net.msg, &net.pks, &kept, true);
                    }
                }
            }

            // A garbage share of party 0 before its valid share is dropped; the valid one is kept.
            let some = &net.shares[..(q + 1).min(n)];
            if !net.huge() {
                let mut dup = vec![garbage(&mut rng, 0)];
                dup.extend(some.iter().cloned());
                let kept = net.combine(model, "garbage before all", &net.pks, &net.msg, &dup);
                assert_eq!(kept.unwrap()[0], net.shares[0]);
            }
            // Shares of another statement fail to verify; a missing key rejects the party.
            let mut other = net.msg.clone();
            other[0] ^= 0x55;
            net.combine(model, "other msg", &net.pks, &other, &some[..3]);
            net.combine(model, "no keys", &[], &net.msg, some);
            // Wrong message lengths verify nothing, even though the shares are honest.
            let mut longer = net.msg.clone();
            longer.push(0);
            for (name, msg) in [("msg short", &net.msg[..m - 1]), ("msg long", &longer[..])] {
                assert!(net.combine(model, name, &net.pks, msg, some).is_none());
            }
            // Duplicate flood: junk and valid copies of every party's share. The first verifying
            // share of each party is kept, and the lowest `2f+1` parties win.
            if !net.huge() {
                let junk = if net.heavy() { 1 } else { 3 };
                let mut flood = Vec::new();
                for share in &net.shares[..(q + 2).min(n)] {
                    for _ in 0..junk {
                        flood.push(garbage(&mut rng, share.party));
                    }
                    flood.push(share.clone());
                    flood.push(share.clone());
                }
                let kept = net.combine(model, "duplicate flood", &net.pks, &net.msg, &flood);
                assert_eq!(kept.unwrap(), net.shares[..q].to_vec());
                flood.reverse();
                let kept = net.combine(model, "reversed flood", &net.pks, &net.msg, &flood);
                assert_eq!(kept.unwrap(), net.shares[..q].to_vec());
            }
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn qverify_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(5);
        for (kind, n, m) in configs() {
            let net = Net::build(&mut rng, kind, n, m);
            let l = &net.layout;
            let q = l.quorum();
            let (ctx, msg, pks) = (net.ctx, &net.msg[..], &net.pks[..]);

            let mut ids: Vec<usize> = (0..n).collect();
            ids.shuffle(&mut rng);
            let mut picked = ids[..q].to_vec();
            picked.sort();
            let quorum: Vec<QShare> = picked.iter().map(|&i| net.shares[i].clone()).collect();
            let outside = ids[q..].first().copied();

            net.check(model, "quorum", ctx, msg, pks, &quorum, true);
            // `qVerify` wants exactly 2f+1 shares.
            net.check(model, "all parties", ctx, msg, pks, &net.shares, false);
            let mut plus_one: Vec<QShare> = quorum.clone();
            let extra = (0..n).find(|i| !picked.contains(i)).unwrap();
            plus_one.push(net.shares[extra].clone());
            plus_one.sort_by_key(|s| s.party);
            net.check(model, "quorum plus one", ctx, msg, pks, &plus_one, false);

            // Cross-check Lean's own public keys for a few parties.
            for &i in picked.iter().take(3) {
                let resp = model.ask(json!({
                    "op": "qots_pk", "party": i, "ctx": ctx, "sk": digests_json(&net.sks[i]),
                }));
                assert_eq!(parse_digests(&resp), net.pks[i], "pk of party {i}");
            }

            let mut bad_msg = msg.to_vec();
            bad_msg[rng.gen_range(0..m)] ^= 1 << rng.gen_range(0..8);
            net.check(
                model,
                "tampered message byte",
                ctx,
                &bad_msg,
                pks,
                &quorum,
                false,
            );
            net.check(
                model,
                "short message",
                ctx,
                &msg[..m - 1],
                pks,
                &quorum,
                false,
            );
            let mut long_msg = msg.to_vec();
            long_msg.push(0);
            net.check(model, "long message", ctx, &long_msg, pks, &quorum, false);
            net.check(model, "other ctx", ctx + 1, msg, pks, &quorum, false);

            let mut tampered = quorum.clone();
            // In heavy configs defects sit in the first share: Lean stops at the first failure.
            let defect = if net.heavy() { 0 } else { rng.gen_range(0..q) };
            let (si, di) = (defect, rng.gen_range(0..=l.d()));
            tampered[si].sig[di] = rand_digest(&mut rng);
            net.check(
                model,
                "tampered chain value",
                ctx,
                msg,
                pks,
                &tampered,
                false,
            );
            let mut flipped = quorum.clone();
            flip_digest_byte(&mut rng, &mut flipped[si].sig[di]);
            net.check(model, "flipped chain value", ctx, msg, pks, &flipped, false);

            net.check(
                model,
                "short quorum",
                ctx,
                msg,
                pks,
                &quorum[..q - 1],
                false,
            );
            net.check(model, "empty attestation", ctx, msg, pks, &[], false);

            let mut dup = quorum.clone();
            dup.insert(1, quorum[1].clone());
            net.check(model, "duplicate party", ctx, msg, pks, &dup, false);

            let mut swapped = quorum.clone();
            swapped.swap(0, 1);
            net.check(
                model,
                "non-increasing order",
                ctx,
                msg,
                pks,
                &swapped,
                false,
            );
            let mut reversed = quorum.clone();
            reversed.reverse();
            net.check(model, "reversed order", ctx, msg, pks, &reversed, false);

            for beyond in [n, n + 5] {
                let mut oob = quorum.clone();
                oob.last_mut().unwrap().party = beyond;
                net.check(model, "party >= n", ctx, msg, pks, &oob, false);
            }
            let mut extra = net.shares.clone();
            extra.push(QShare {
                party: n,
                sig: net.shares[0].sig.clone(),
            });
            net.check(model, "extra party n", ctx, msg, pks, &extra, false);

            let mut short_sig = quorum.clone();
            short_sig[si].sig.pop();
            net.check(model, "short signature", ctx, msg, pks, &short_sig, false);
            let mut long_sig = quorum.clone();
            long_sig[si].sig.push(rand_digest(&mut rng));
            net.check(model, "long signature", ctx, msg, pks, &long_sig, false);
            let mut no_sig = quorum.clone();
            no_sig[si].sig.clear();
            net.check(model, "empty signature", ctx, msg, pks, &no_sig, false);

            let mut swapped_sigs = quorum.clone();
            let sig0 = swapped_sigs[0].sig.clone();
            swapped_sigs[0].sig = swapped_sigs[1].sig.clone();
            swapped_sigs[1].sig = sig0;
            net.check(
                model,
                "swapped signatures",
                ctx,
                msg,
                pks,
                &swapped_sigs,
                false,
            );

            // A corrupt party in the quorum publishes a key that does not match its share.
            let bad_party = quorum[if net.heavy() { 0 } else { rng.gen_range(0..q) }].party;
            let mut bad_pks = net.pks.clone();
            bad_pks[bad_party] = (0..=l.d()).map(|_| rand_digest(&mut rng)).collect();
            net.check(
                model,
                "corrupt party bad key",
                ctx,
                msg,
                &bad_pks,
                &quorum,
                false,
            );
            bad_pks[bad_party] = vec![];
            net.check(
                model,
                "corrupt party empty key",
                ctx,
                msg,
                &bad_pks,
                &quorum,
                false,
            );
            // A signer without a key entry is unknown and rejected.
            let last = quorum[if net.heavy() { 0 } else { q - 1 }].party;
            net.check(
                model,
                "unknown party",
                ctx,
                msg,
                &pks[..last],
                &quorum,
                false,
            );

            // A bad key outside the attestation does not matter.
            if let Some(o) = outside.filter(|_| !net.heavy()) {
                let mut pks2 = net.pks.clone();
                pks2[o] = vec![];
                net.check(
                    model,
                    "bad key of non-signer",
                    ctx,
                    msg,
                    &pks2,
                    &quorum,
                    true,
                );
            }
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn attest_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(6);
        for (kind, n, m) in configs() {
            let net = Net::build(&mut rng, kind, n, m);
            let l = &net.layout;
            let q = l.quorum();
            // Combine and verify are checked on their own at every size; attest adds the signing.
            let cases = if l.quorum() * (l.d() + 1) > 250 {
                vec![]
            } else if net.heavy() {
                vec![0]
            } else {
                (0..6).collect()
            };
            for case in cases {
                // Distinct signers, then duplicates, in shuffled order.
                let distinct = [q, q + 1, q - 1, n, q, 2 * l.f()][case].min(n);
                let mut parties: Vec<usize> = (0..n).collect();
                parties.shuffle(&mut rng);
                parties.truncate(distinct);
                let dups = if net.heavy() { 3 } else { distinct };
                for _ in 0..rng.gen_range(0..=dups) {
                    parties.push(parties[rng.gen_range(0..distinct)]);
                }
                parties.shuffle(&mut rng);

                let mut req = req_layout("attest", kind, n, m);
                req["ctx"] = json!(net.ctx);
                req["msg"] = json!(hex(&net.msg));
                req["sks"] = pks_json(&net.sks);
                req["parties"] = json!(parties);
                let lean = model.ask(req);

                let shares: Vec<QShare> = parties.iter().map(|&i| net.shares[i].clone()).collect();
                let tag = format!("{kind:?} n={n} case {case}");
                match q_combine(&ToyHash, net.ctx, l, &net.pks, &net.msg, &shares) {
                    None => {
                        assert!(lean["combined"].is_null(), "{tag}: Lean combined");
                        assert!(lean["verified"].is_null(), "{tag}");
                        assert!(distinct < q, "{tag}: Rust failed to combine a quorum");
                    }
                    Some(att) => {
                        assert_eq!(parse_shares(&lean["combined"]), att, "{tag}: combined");
                        assert!(
                            q_verify(&ToyHash, net.ctx, l, &net.pks, &net.msg, &att),
                            "{tag}: Rust rejects its own attestation"
                        );
                        assert_eq!(lean["verified"].as_bool(), Some(true), "{tag}: verified");
                    }
                }
            }
        }
    });
}

#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn share_signing_rejects_wrong_length_keys_like_the_model() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(8);
        for (kind, n, m) in [(Kind::Striped, 10, 7), (Kind::Cohort, 200, 32)] {
            let net = Net::build(&mut rng, kind, n, m);
            let d = net.layout.d();
            for len in [0, d, d + 1, d + 2] {
                let mut sks = net.sks.clone();
                sks[0] = (0..len).map(|_| rand_digest(&mut rng)).collect();
                let mut req = req_layout("attest", kind, n, m);
                req["ctx"] = json!(net.ctx);
                req["msg"] = json!(hex(&net.msg));
                req["sks"] = pks_json(&sks);
                req["parties"] = json!([0]);
                let lean = model.ask(req);
                let rust = q_share_sign(&ToyHash, net.ctx, &net.layout, &sks[0], 0, &net.msg);
                assert_eq!(rust.is_some(), len == d + 1, "{kind:?} len={len}");
                assert_eq!(lean.is_null(), rust.is_none(), "{kind:?} len={len}");
            }
            // Parties outside the layout cannot sign, nor can a wrong-length message be signed.
            assert!(
                q_share_sign(&ToyHash, net.ctx, &net.layout, &net.sks[0], n, &net.msg).is_none()
            );
            for len in [0, m - 1, m + 1] {
                let msg = vec![0u8; len];
                let sk = &net.sks[0];
                assert!(q_share_sign(&ToyHash, net.ctx, &net.layout, sk, 0, &msg).is_none());
            }
        }
    });
}

/// The signature value of chain `chain` at step `to`, derived from the value at step `from`
/// without the secret key: forward by hashing, backward by inverting `ToyHash`.
fn move_along_chain(key: KeyId, chain: u64, from: u64, to: u64, x: Digest) -> Digest {
    if to >= from {
        return iter(&ToyHash, key, chain, from, to - from, x);
    }
    (to..from).rev().fold(x, |x, step| {
        let tweak = Tweak { key, chain, step };
        ToyHash.invert_step(tweak, &x)
    })
}

/// `ToyHash` is invertible, so a share for a *different* word can be built from an honest share
/// alone. Both implementations must accept the result: acceptance is tested on non-honest inputs.
#[test]
#[ignore = "needs the Lean model; run via scripts/gate.sh"]
fn forged_accept_matches() {
    with_model(|model| {
        let mut rng = ChaCha8Rng::seed_from_u64(9);
        for (kind, n, m) in configs() {
            let net = Net::build(&mut rng, kind, n, m);
            let l = &net.layout;
            let mut forged_msg = net.msg.clone();
            forged_msg[rng.gen_range(0..m)] ^= 0x80;
            let encoded = l.encode_statement(&forged_msg);
            let mut forged_any = false;
            let forged: Vec<QShare> = net
                .shares
                .iter()
                .map(|honest| {
                    let key = KeyId {
                        party: honest.party as u64,
                        ctx: net.ctx,
                    };
                    let e = exposures(&l.word(&net.msg, honest.party));
                    let e2 = exposures(&l.word_of(&encoded, honest.party));
                    let sig = (0..e.len())
                        .map(|j| move_along_chain(key, j as u64, e[j], e2[j], honest.sig[j]))
                        .collect();
                    let share = QShare {
                        party: honest.party,
                        sig,
                    };
                    forged_any |= share != *honest;
                    // The inverse chain walk reproduces what the key owner would sign.
                    let signed = q_share_sign(
                        &ToyHash,
                        net.ctx,
                        l,
                        &net.sks[honest.party],
                        honest.party,
                        &forged_msg,
                    );
                    assert_eq!(signed.as_ref(), Some(&share), "{kind:?} n={n}");
                    share
                })
                .collect();
            assert!(
                forged_any,
                "{kind:?} n={n}: the forged message changes no word"
            );
            let quorum = &forged[..l.quorum()];
            net.check(
                model,
                "forged statement accepted",
                net.ctx,
                &forged_msg,
                &net.pks,
                quorum,
                true,
            );
            // Forged shares verify on the original statement only if they equal the honest ones.
            let unchanged = quorum.iter().all(|s| *s == net.shares[s.party]);
            net.check(
                model,
                "forged shares on the original statement",
                net.ctx,
                &net.msg,
                &net.pks,
                quorum,
                unchanged,
            );
            if !net.huge() {
                let some = &forged[..(l.quorum() + 1).min(n)];
                let kept = net.combine(model, "forged combine", &net.pks, &forged_msg, some);
                assert_eq!(kept.as_deref(), Some(quorum));
            }
        }
    });
}
