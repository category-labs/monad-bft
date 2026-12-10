//! Rust-only properties with the production hash (no Lean model needed).

use std::{collections::BTreeSet, ops::Range};

use monad_pq_quasi::{
    assignment::Layout,
    gf256::Gf256,
    hash::{Blake3Hash, Digest, KeyId},
    key::{OneTimeKey, derive_sk},
    qots::{qots_pk, qots_sign, qots_verify},
    quasi::{QShare, q_combine, q_share_sign, q_share_verify, q_verify},
};
use proptest::prelude::*;
use rand::{RngCore, SeedableRng, seq::SliceRandom};
use rand_chacha::ChaCha8Rng;

const DOMAIN: [u8; 32] = [0xD0; 32];

fn seed_of(seed: u64) -> [u8; 32] {
    let mut s = [0u8; 32];
    ChaCha8Rng::seed_from_u64(seed).fill_bytes(&mut s);
    s
}

fn keys(seed: u64, n: usize, d: usize, ctx: u64) -> (Vec<Vec<Digest>>, Vec<Vec<Digest>>) {
    let h = Blake3Hash::new(DOMAIN);
    let seed = seed_of(seed);
    let sks: Vec<Vec<Digest>> = (0..n)
        .map(|i| {
            derive_sk(
                &seed,
                &DOMAIN,
                KeyId {
                    party: i as u64,
                    ctx,
                },
                d,
            )
        })
        .collect();
    let pks = sks
        .iter()
        .enumerate()
        .map(|(i, sk)| {
            let key = KeyId {
                party: i as u64,
                ctx,
            };
            qots_pk(&h, key, sk).unwrap()
        })
        .collect();
    (sks, pks)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]

    #[test]
    fn cohort_200_round_trip(seed in any::<u64>(), ctx in any::<u64>(), msg in prop::collection::vec(any::<u8>(), 32)) {
        let h = Blake3Hash::new(DOMAIN);
        let layout = Layout::cohort(200, 32).unwrap();
        let (sks, pks) = keys(seed, 200, layout.d(), ctx);
        let mut rng = ChaCha8Rng::seed_from_u64(seed ^ 1);
        let mut shares: Vec<QShare> = (0..200)
            .map(|i| q_share_sign(&h, ctx, &layout, &sks[i], i, &msg).unwrap())
            .collect();
        shares.shuffle(&mut rng);
        shares.truncate(layout.quorum() + 5);
        // A garbage share of a low party must not block the quorum.
        shares.insert(0, QShare { party: 0, sig: vec![[9u8; 32]; 2] });
        let att = q_combine(&h, ctx, &layout, &pks, &msg, &shares).unwrap();
        prop_assert_eq!(att.len(), layout.quorum());
        prop_assert!(att.iter().all(|s| q_share_verify(&h, ctx, &layout, &pks[s.party], &msg, s)));
        prop_assert!(q_verify(&h, ctx, &layout, &pks, &msg, &att));

        let mut bad_msg = msg.clone();
        bad_msg[(seed % 32) as usize] ^= 1;
        prop_assert!(!q_verify(&h, ctx, &layout, &pks, &bad_msg, &att));
        prop_assert!(!q_verify(&h, ctx ^ 1, &layout, &pks, &msg, &att));
        prop_assert!(!q_verify(&h, ctx, &layout, &pks, &msg, &att[1..]));
        prop_assert!(!q_verify(&h, ctx, &layout, &pks[..100], &msg, &att));
        let mut forged = att;
        forged[0].sig[0][0] ^= 1;
        prop_assert!(!q_verify(&h, ctx, &layout, &pks, &msg, &forged));
    }

    #[test]
    fn one_time_key_signs_like_the_free_functions(seed in any::<u64>(), ctx in any::<u64>(), msg in prop::collection::vec(any::<u8>(), 20)) {
        let h = Blake3Hash::new(DOMAIN);
        let layout = Layout::striped(10, 20).unwrap();
        let seed = seed_of(seed);
        let key = KeyId { party: 4, ctx };
        let otk = OneTimeKey::derive(&seed, &h, key, layout.d());
        let pk = otk.public_key(&h);
        let share = otk.sign(&h, &layout, &msg).unwrap();
        let sk = derive_sk(&seed, &DOMAIN, key, layout.d());
        prop_assert_eq!(&share, &q_share_sign(&h, ctx, &layout, &sk, 4, &msg).unwrap());
        prop_assert!(q_share_verify(&h, ctx, &layout, &pk, &msg, &share));
    }

    #[test]
    fn qots_round_trip_and_wrong_word(seed in any::<u64>(), word in prop::collection::vec(any::<u8>(), 0..6), idx in any::<prop::sample::Index>()) {
        let h = Blake3Hash::new(DOMAIN);
        let key = KeyId { party: 3, ctx: seed };
        let (sks, _) = keys(seed, 1, word.len(), seed);
        let sk = &sks[0];
        let pk = qots_pk(&h, key, sk).unwrap();
        let sig = qots_sign(&h, key, sk, &word).unwrap();
        prop_assert!(qots_verify(&h, key, &pk, &word, &sig));
        if !word.is_empty() {
            let mut other = word.clone();
            let j = idx.index(word.len());
            other[j] = other[j].wrapping_add(1);
            prop_assert!(!qots_verify(&h, key, &pk, &other, &sig));
        }
    }

    // Coverage(f): any f+1 parties cover at least k distinct coordinates of every block.
    #[test]
    fn layouts_cover(n in 4usize..=256, m in 1usize..=64, pick in any::<u64>(), cohort in any::<bool>()) {
        let Some(layout) = (if cohort { Layout::cohort(n, m) } else { Layout::striped(n, m) }) else {
            return Ok(());
        };
        let mut rng = ChaCha8Rng::seed_from_u64(pick);
        let mut parties: Vec<usize> = (0..n).collect();
        parties.shuffle(&mut rng);
        let coords: BTreeSet<usize> = parties[..layout.f() + 1]
            .iter()
            .flat_map(|&i| layout.coords(i))
            .collect();
        for b in layout.blocks() {
            let covered = coords.iter().filter(|&&c| b.base <= c && c < b.base + b.len).count();
            prop_assert!(covered >= b.k, "block {:?} covered {}", b, covered);
        }
    }
}

/// Coefficients (constant term first) of `∏ (x + a)` over the given evaluation points.
fn vanishing_poly(points: &[u8]) -> Vec<Gf256> {
    let mut poly = vec![Gf256::ONE];
    for &a in points {
        let mut next = vec![Gf256::ZERO; poly.len() + 1];
        for (i, &c) in poly.iter().enumerate() {
            next[i + 1] = next[i + 1] + c;
            next[i] = next[i] + c * Gf256(a);
        }
        poly = next;
    }
    poly
}

/// `msg + r·∏(x − α_a)`: another message with the same values at the points `a`.
fn agree_on(msg: &[u8], points: &[u8], r: u8) -> Vec<u8> {
    let mut out = msg.to_vec();
    for (i, c) in vanishing_poly(points).into_iter().enumerate() {
        out[i] ^= (c * Gf256(r)).0;
    }
    out
}

// Caveat, not a bug: unforgeability holds only if all honest parties sign the same statement in the
// ctx. With split views, a verifying attestation can exist on a statement nobody honest signed.
#[test]
fn split_view_attestation_verifies_on_statement_no_honest_party_signed() {
    let h = Blake3Hash::new(DOMAIN);
    let layout = Layout::cohort(200, 32).unwrap();
    assert_eq!((layout.f(), layout.quorum()), (66, 133));
    let ctx = 7;
    let (sks, pks) = keys(11, 200, layout.d(), ctx);
    let target: Vec<u8> = (0..32u8)
        .map(|i| i.wrapping_mul(37).wrapping_add(5))
        .collect();

    // Coordinate of party i is i / 2: group A covers coordinates 0..=16, B covers 17..=33.
    let (mut group_a, mut group_b) = (0..34usize, 34..67usize);
    let coord_points = |g: &Range<usize>| -> Vec<u8> {
        let set: BTreeSet<u8> = g.clone().map(|i| layout.coords(i)[0] as u8).collect();
        set.into_iter().collect()
    };
    let (points_a, points_b) = (coord_points(&group_a), coord_points(&group_b));
    assert!(points_a.len() < layout.m() && points_b.len() < layout.m());
    let msg_a = agree_on(&target, &points_a, 1);
    let msg_b = agree_on(&target, &points_b, 1);
    assert!(msg_a != target && msg_b != target && msg_a != msg_b);

    // f + 1 = 67 honest signers split across two statements; f = 66 corrupt ones sign the target.
    let sign = |i: usize, msg: &[u8]| q_share_sign(&h, ctx, &layout, &sks[i], i, msg).unwrap();
    let honest = group_a
        .clone()
        .map(|i| sign(i, &msg_a))
        .chain(group_b.clone().map(|i| sign(i, &msg_b)));
    let corrupt = (67..133).map(|i| sign(i, &target));
    let shares: Vec<QShare> = honest.chain(corrupt).collect();
    assert_eq!(shares.len(), layout.quorum());

    let att = q_combine(&h, ctx, &layout, &pks, &target, &shares).unwrap();
    assert!(q_verify(&h, ctx, &layout, &pks, &target, &att));
    // Each honest party signed another statement, whose word equals the target's at its coordinate.
    assert!(
        group_a.all(|i| layout.word(&msg_a, i) == layout.word(&target, i))
            && group_b.all(|i| layout.word(&msg_b, i) == layout.word(&target, i))
    );
    // The same shares do not attest the honest statements: the corrupt words differ there.
    assert!(!q_verify(&h, ctx, &layout, &pks, &msg_a, &att));
    assert!(!q_verify(&h, ctx, &layout, &pks, &msg_b, &att));
}
