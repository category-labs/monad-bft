//! Certificate benchmarks for a chain of n = 200 validators attesting a 32-byte statement,
//! for both layouts that exist at that size.

use std::hint::black_box;

use criterion::{BatchSize, Criterion, criterion_group};
use monad_pq_quasi::{
    assignment::Layout,
    hash::{Blake3Hash, KeyId},
    key::{OneTimeKey, derive_sk},
    quasi::{QShare, q_combine, q_share_sign, q_share_verify, q_verify},
};
use rand::{Rng, SeedableRng, seq::SliceRandom};
use rand_chacha::ChaCha8Rng;

const N: usize = 200;
const M: usize = 32;
const CTX: u64 = 1;
const DIGEST_BYTES: usize = 32;
const DOMAIN: [u8; 32] = [0x42; 32];
/// The party whose single-party costs are measured; costs depend on its word.
const PARTY: usize = 17;

/// Everything built outside the timed closures for one layout.
struct Fixture {
    layout: Layout,
    hash: Blake3Hash,
    seeds: Vec<[u8; 32]>,
    msg: [u8; M],
    pks: Vec<Vec<[u8; 32]>>,
    /// Valid shares of all parties, in party order.
    shares: Vec<QShare>,
    /// A quorum of shares from random distinct parties, sorted by party.
    attestation: Vec<QShare>,
}

fn key_id(party: usize) -> KeyId {
    KeyId {
        party: party as u64,
        ctx: CTX,
    }
}

fn fixture(layout: Layout) -> Fixture {
    let mut rng = ChaCha8Rng::seed_from_u64(0x9a51);
    let hash = Blake3Hash::new(DOMAIN);
    let mut msg = [0u8; M];
    rng.fill(&mut msg[..]);
    let seeds: Vec<[u8; 32]> = (0..N).map(|_| rng.r#gen()).collect();
    let mut pks = Vec::with_capacity(N);
    let mut shares = Vec::with_capacity(N);
    for (party, seed) in seeds.iter().enumerate() {
        let key = OneTimeKey::derive(seed, &hash, key_id(party), layout.d());
        pks.push(key.public_key(&hash));
        shares.push(key.sign(&hash, &layout, &msg).expect("valid key"));
    }
    let mut parties: Vec<usize> = (0..N).collect();
    parties.shuffle(&mut rng);
    parties.truncate(layout.quorum());
    parties.sort_unstable();
    let attestation = parties.iter().map(|&p| shares[p].clone()).collect();
    Fixture {
        layout,
        hash,
        seeds,
        msg,
        pks,
        shares,
        attestation,
    }
}

/// Size summary, printed once per layout before the timings.
fn print_sizes(name: &str, fx: &Fixture) {
    let l = &fx.layout;
    let m_hat: usize = l.blocks().iter().map(|b| b.len).sum();
    let sig_bytes = fx.shares[0].sig.len() * DIGEST_BYTES;
    let bitmap = N.div_ceil(8);
    let cert = bitmap + l.quorum() * sig_bytes;
    println!("== size summary: {name} (n={N}, f={}, m={M}) ==", l.f());
    println!("  d = {}, m_hat = {m_hat}", l.d());
    println!("  digests per share = d+1 = {}", l.d() + 1);
    println!("  bytes per share signature = (d+1)*32 = {sig_bytes}");
    println!(
        "  certificate ({} shares) = {bitmap} B bitmap + {} * {sig_bytes} B = {cert} B",
        l.quorum(),
        l.quorum()
    );
    println!("    (bitmap of ceil(n/8) bytes marks the signers; signatures follow in party order,");
    println!("     no per-share party index, ctx and statement carried outside the certificate)");
    println!(
        "  public key bytes per validator = (d+1)*32 = {}",
        fx.pks[0].len() * DIGEST_BYTES
    );
}

fn bench_layout(c: &mut Criterion, name: &str, layout: Layout) {
    let fx = fixture(layout);
    print_sizes(name, &fx);
    let Fixture {
        layout,
        hash,
        seeds,
        msg,
        pks,
        shares,
        attestation,
    } = &fx;
    let d = layout.d();
    // Time the accepting paths only: a broken fixture would otherwise time an early reject.
    assert!(q_share_verify(
        hash,
        CTX,
        layout,
        &pks[PARTY],
        msg,
        &shares[PARTY]
    ));
    assert!(q_verify(hash, CTX, layout, pks, msg, attestation));
    assert!(q_combine(hash, CTX, layout, pks, msg, shares).is_some());
    let mut group = c.benchmark_group(name);

    group.bench_function("keygen_one_party", |b| {
        b.iter(|| {
            let key = OneTimeKey::derive(&seeds[PARTY], hash, key_id(PARTY), d);
            black_box(key.public_key(hash))
        })
    });

    group.bench_function("sign_one_share", |b| {
        b.iter_batched(
            || OneTimeKey::derive(&seeds[PARTY], hash, key_id(PARTY), d),
            |key| black_box(key.sign(hash, layout, msg)),
            BatchSize::SmallInput,
        )
    });

    group.bench_function("verify_one_share", |b| {
        b.iter(|| {
            black_box(q_share_verify(
                hash,
                CTX,
                layout,
                &pks[PARTY],
                msg,
                &shares[PARTY],
            ))
        })
    });

    let combine_133: Vec<QShare> = attestation.clone();
    group.bench_function("combine_133", |b| {
        b.iter(|| black_box(q_combine(hash, CTX, layout, pks, msg, &combine_133)))
    });

    let mut combine_200 = shares.clone();
    combine_200.shuffle(&mut ChaCha8Rng::seed_from_u64(0x200));
    group.bench_function("combine_200", |b| {
        b.iter(|| black_box(q_combine(hash, CTX, layout, pks, msg, &combine_200)))
    });

    group.bench_function("verify_certificate", |b| {
        b.iter(|| black_box(q_verify(hash, CTX, layout, pks, msg, attestation)))
    });

    // Sequential signing CPU of the first 2f+1 validators.
    group.bench_function("sign_all_133", |b| {
        b.iter_batched(
            || {
                (0..layout.quorum())
                    .map(|p| derive_sk(&seeds[p], hash.domain(), key_id(p), d))
                    .collect::<Vec<_>>()
            },
            |sks| {
                for (p, sk) in sks.iter().enumerate() {
                    black_box(q_share_sign(hash, CTX, layout, sk, p, msg));
                }
            },
            BatchSize::LargeInput,
        )
    });

    group.finish();
}

fn certificate(c: &mut Criterion) {
    bench_layout(c, "cohort", Layout::cohort(N, M).expect("cohort(200, 32)"));
    bench_layout(
        c,
        "striped",
        Layout::striped(N, M).expect("striped(200, 32)"),
    );
}

criterion_group!(benches, certificate);

fn main() {
    benches();
    Criterion::default().configure_from_args().final_summary();
}
