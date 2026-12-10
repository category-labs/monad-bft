//! Mirrors `Defs/Quasi.lean`.
//!
//! `pks[i]` is party `i`'s public key. A party without an entry is rejected; Lean models that as the
//! empty key, which never verifies because every word has `d >= 1` and a key needs `d + 1` digests.

use crate::{
    assignment::Layout,
    gf256::Gf256,
    hash::{ChainHash, Digest, KeyId},
    qots::{qots_sign, qots_verify},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QShare {
    pub party: usize,
    pub sig: Vec<Digest>,
}

/// Lean `qShareSign`. `None` unless `party < n`, `msg.len() = m` and `sk.len() = d + 1` (the length
/// check is stricter than Lean, whose `qShareVerify` rejects such shares anyway).
///
/// Sign only a statement fixed for `ctx` before signing; see the split-view caveat in the crate docs.
pub fn q_share_sign<H: ChainHash>(
    h: &H,
    ctx: u64,
    layout: &Layout,
    sk: &[Digest],
    party: usize,
    msg: &[u8],
) -> Option<QShare> {
    if party >= layout.n() || msg.len() != layout.m() {
        return None;
    }
    let key = KeyId {
        party: party as u64,
        ctx,
    };
    Some(QShare {
        party,
        sig: qots_sign(h, key, sk, &layout.word(msg, party))?,
    })
}

/// Lean `canonical`: parties strictly increasing and below `n`.
pub fn canonical(layout: &Layout, att: &[QShare]) -> bool {
    att.iter().all(|s| s.party < layout.n()) && att.windows(2).all(|w| w[0].party < w[1].party)
}

fn share_verify_encoded<H: ChainHash>(
    h: &H,
    ctx: u64,
    layout: &Layout,
    encoded: &[Gf256],
    pk: &[Digest],
    share: &QShare,
) -> bool {
    let key = KeyId {
        party: share.party as u64,
        ctx,
    };
    share.party < layout.n()
        && qots_verify(
            h,
            key,
            pk,
            &layout.word_of(encoded, share.party),
            &share.sig,
        )
}

/// Lean `qShareVerify`, with `pk` the key of `share.party`.
pub fn q_share_verify<H: ChainHash>(
    h: &H,
    ctx: u64,
    layout: &Layout,
    pk: &[Digest],
    msg: &[u8],
    share: &QShare,
) -> bool {
    msg.len() == layout.m()
        && share_verify_encoded(h, ctx, layout, &layout.encode_statement(msg), pk, share)
}

/// Lean `qCombine`: drop shares that do not verify, stable-sort by party, keep the first share per
/// party and take the `2f+1` lowest parties. `None` unless that gives exactly `2f+1` shares.
///
/// Sorts first and verifies lazily in party order, so a party's later duplicates and parties past
/// the quorum are never verified; the result is the same as filtering first.
pub fn q_combine<H: ChainHash>(
    h: &H,
    ctx: u64,
    layout: &Layout,
    pks: &[Vec<Digest>],
    msg: &[u8],
    shares: &[QShare],
) -> Option<Vec<QShare>> {
    if msg.len() != layout.m() {
        return None;
    }
    let encoded = layout.encode_statement(msg);
    let mut sorted: Vec<&QShare> = shares.iter().collect();
    sorted.sort_by_key(|s| s.party);
    let mut kept: Vec<QShare> = Vec::with_capacity(layout.quorum());
    for s in sorted {
        if kept.len() == layout.quorum() {
            break;
        }
        if kept.last().is_some_and(|k| k.party == s.party) {
            continue;
        }
        if pks
            .get(s.party)
            .is_some_and(|pk| share_verify_encoded(h, ctx, layout, &encoded, pk, s))
        {
            kept.push(s.clone());
        }
    }
    (kept.len() == layout.quorum()).then_some(kept)
}

/// Lean `qVerify`: `msg` has length `m` and `att` is a canonical attestation of exactly `2f+1`
/// shares, each verifying on its party's word of `msg`.
pub fn q_verify<H: ChainHash>(
    h: &H,
    ctx: u64,
    layout: &Layout,
    pks: &[Vec<Digest>],
    msg: &[u8],
    att: &[QShare],
) -> bool {
    if msg.len() != layout.m() || !canonical(layout, att) || att.len() != layout.quorum() {
        return false;
    }
    let encoded = layout.encode_statement(msg);
    att.iter().all(|s| {
        pks.get(s.party)
            .is_some_and(|pk| share_verify_encoded(h, ctx, layout, &encoded, pk, s))
    })
}
