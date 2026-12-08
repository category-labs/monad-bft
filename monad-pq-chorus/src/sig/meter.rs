// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

//! Process-wide counters of signature operations, for evaluation runs.
//!
//! Every `PqSigner::sign` and `PqVerifier::verify` of the schemes in this
//! crate reports here, keyed by scheme, operation and signing domain. The
//! domain is read from the signed bytes (`SigningDomain::PREFIX`, e.g.
//! `\x18monad/pq-cadence/vote/1\n` -> `vote`), so a message kind that a
//! later runtime adds is counted under its own domain name without a change
//! here; bytes without a well-formed prefix count as `other`.
//!
//! Without the `metering` feature, `record` is empty and inlined away, and
//! `snapshot` returns nothing. The counters are global: a reader that runs
//! several simulations in one process takes the difference of two
//! snapshots and runs them one at a time.

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum SigOp {
    Sign,
    Verify,
    // a verification that returned false
    VerifyFailed,
}

impl SigOp {
    pub fn name(self) -> &'static str {
        match self {
            SigOp::Sign => "sign",
            SigOp::Verify => "verify",
            SigOp::VerifyFailed => "verify-failed",
        }
    }
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub struct SigCount {
    pub scheme: &'static str,
    pub domain: String,
    pub op: SigOp,
    pub count: u64,
}

pub const ENABLED: bool = cfg!(feature = "metering");

pub const STUB: &str = "stub";
pub const ML_DSA_44: &str = "ml-dsa-44";

const DOMAIN_ROOT: &str = "monad/pq-cadence/";

/// The domain name in `msg`'s signing prefix, without the protocol root
/// and the version: `vote`, `path-vote`, ...; `other` if there is none.
pub fn domain_of(msg: &[u8]) -> &str {
    let Some((&len, rest)) = msg.split_first() else {
        return "other";
    };
    let Some(prefix) = rest.get(..usize::from(len)) else {
        return "other";
    };
    let Ok(prefix) = std::str::from_utf8(prefix) else {
        return "other";
    };
    let Some(prefix) = prefix.strip_suffix('\n') else {
        return "other";
    };
    let name = prefix.strip_prefix(DOMAIN_ROOT).unwrap_or(prefix);
    // drop a trailing "/<version>"
    let name = match name.rsplit_once('/') {
        Some((name, version)) if version.chars().all(|c| c.is_ascii_digit()) => name,
        _ => name,
    };
    if name.is_empty() { "other" } else { name }
}

#[cfg(feature = "metering")]
mod imp {
    use std::{
        collections::BTreeMap,
        sync::{Mutex, PoisonError},
    };

    use super::{SigCount, SigOp, domain_of};

    type Counts = BTreeMap<&'static str, BTreeMap<String, [u64; 3]>>;

    static COUNTS: Mutex<Counts> = Mutex::new(BTreeMap::new());

    fn index(op: SigOp) -> usize {
        match op {
            SigOp::Sign => 0,
            SigOp::Verify => 1,
            SigOp::VerifyFailed => 2,
        }
    }

    pub fn record(scheme: &'static str, op: SigOp, msg: &[u8]) {
        let domain = domain_of(msg);
        let mut counts = COUNTS.lock().unwrap_or_else(PoisonError::into_inner);
        let domains = counts.entry(scheme).or_default();
        let row = match domains.get_mut(domain) {
            Some(row) => row,
            None => domains.entry(domain.to_owned()).or_default(),
        };
        row[index(op)] += 1;
    }

    pub fn snapshot() -> Vec<SigCount> {
        let counts = COUNTS.lock().unwrap_or_else(PoisonError::into_inner);
        let ops = [SigOp::Sign, SigOp::Verify, SigOp::VerifyFailed];
        let mut out = Vec::new();
        for (&scheme, domains) in counts.iter() {
            for (domain, row) in domains {
                for op in ops {
                    let count = row[index(op)];
                    if count > 0 {
                        out.push(SigCount {
                            scheme,
                            domain: domain.clone(),
                            op,
                            count,
                        });
                    }
                }
            }
        }
        out
    }
}

/// Counts one operation of `scheme` over the signed bytes `msg`.
#[cfg(feature = "metering")]
pub fn record(scheme: &'static str, op: SigOp, msg: &[u8]) {
    imp::record(scheme, op, msg);
}

#[cfg(not(feature = "metering"))]
#[inline(always)]
pub fn record(_scheme: &'static str, _op: SigOp, _msg: &[u8]) {}

/// Counts a verification, and a failed one again as `VerifyFailed`.
#[inline(always)]
pub fn record_verify(scheme: &'static str, msg: &[u8], valid: bool) {
    record(scheme, SigOp::Verify, msg);
    if !valid {
        record(scheme, SigOp::VerifyFailed, msg);
    }
}

/// Every nonzero counter since the process started, in a fixed order.
#[cfg(feature = "metering")]
pub fn snapshot() -> Vec<SigCount> {
    imp::snapshot()
}

#[cfg(not(feature = "metering"))]
pub fn snapshot() -> Vec<SigCount> {
    Vec::new()
}

/// Counts in `after` less those in `before`, keyed as `snapshot` keys them.
pub fn since(before: &[SigCount], after: &[SigCount]) -> Vec<SigCount> {
    after
        .iter()
        .filter_map(|count| {
            let earlier = before
                .iter()
                .find(|b| b.scheme == count.scheme && b.domain == count.domain && b.op == count.op)
                .map_or(0, |b| b.count);
            let delta = count.count - earlier;
            (delta > 0).then(|| SigCount {
                count: delta,
                ..count.clone()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use monad_mcp_cadence::spec::vote::SigningDomain;

    use super::*;
    use crate::sig::{PathVoteDomain, VoteDomain};

    #[test]
    fn domains_are_read_from_the_signing_prefix() {
        let mut vote = VoteDomain::PREFIX.to_vec();
        vote.extend_from_slice(&[0xc1, 0x80]);
        assert_eq!(domain_of(&vote), "vote");
        assert_eq!(domain_of(PathVoteDomain::PREFIX), "path-vote");
        assert_eq!(domain_of(b"\x0eother/range/2\n"), "other/range");
        assert_eq!(domain_of(b""), "other");
        assert_eq!(domain_of(b"\x30short"), "other");
        assert_eq!(domain_of(b"\x03ab\x00"), "other");
    }

    #[cfg(feature = "metering")]
    #[test]
    fn records_count_per_scheme_domain_and_op() {
        let before = snapshot();
        record("test-scheme", SigOp::Sign, VoteDomain::PREFIX);
        record("test-scheme", SigOp::Verify, VoteDomain::PREFIX);
        record("test-scheme", SigOp::Verify, b"junk");
        let delta = since(&before, &snapshot());
        let count = |domain: &str, op| {
            delta
                .iter()
                .find(|c| c.scheme == "test-scheme" && c.domain == domain && c.op == op)
                .map_or(0, |c| c.count)
        };
        assert_eq!(count("vote", SigOp::Sign), 1);
        assert_eq!(count("vote", SigOp::Verify), 1);
        assert_eq!(count("other", SigOp::Verify), 1);
    }
}
