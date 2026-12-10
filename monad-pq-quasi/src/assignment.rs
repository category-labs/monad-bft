//! Mirrors `Defs/Assignment.lean`.

use crate::{gf256::Gf256, rs};

/// Block `b` encodes message bytes `[off, off + k)` to coordinates `[base, base + len)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block {
    pub off: usize,
    pub k: usize,
    pub len: usize,
    pub base: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Construction {
    Striped,
    /// `k` = number of cohorts.
    Cohort {
        k: usize,
    },
}

/// A well-formed layout; only the constructors build one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layout {
    n: usize,
    m: usize,
    f: usize,
    d: usize,
    blocks: Vec<Block>,
    construction: Construction,
}

impl Layout {
    /// Lean `striped`. `None` unless `4 <= n <= 256` and `1 <= m <= 1024`.
    pub fn striped(n: usize, m: usize) -> Option<Layout> {
        if !(4..=256).contains(&n) || !(1..=1024).contains(&m) {
            return None;
        }
        let f = (n - 1) / 3;
        let d = m.div_ceil(f + 1);
        let blocks = (0..d)
            .map(|l| Block {
                off: l * (f + 1),
                k: (f + 1).min(m - l * (f + 1)),
                len: n,
                base: l * n,
            })
            .collect();
        Some(Layout {
            n,
            m,
            f,
            d,
            blocks,
            construction: Construction::Striped,
        })
    }

    /// Lean `cohort`, with `K = n / (3(m-1)+1)`.
    pub fn cohort(n: usize, m: usize) -> Option<Layout> {
        if m < 2 {
            return None;
        }
        let k = n / 3usize.saturating_mul(m - 1).saturating_add(1);
        if k < 1 || n < 4 {
            return None;
        }
        let f = (n - 1) / 3;
        let mh = n.div_ceil(k);
        if (m - 1).saturating_mul(k) <= f && m <= mh && mh <= 256 {
            Some(Layout {
                n,
                m,
                f,
                d: 1,
                blocks: vec![Block {
                    off: 0,
                    k: m,
                    len: mh,
                    base: 0,
                }],
                construction: Construction::Cohort { k },
            })
        } else {
            None
        }
    }

    pub fn n(&self) -> usize {
        self.n
    }

    pub fn m(&self) -> usize {
        self.m
    }

    pub fn f(&self) -> usize {
        self.f
    }

    pub fn d(&self) -> usize {
        self.d
    }

    /// `2f + 1`, the size of an attestation.
    pub fn quorum(&self) -> usize {
        2 * self.f + 1
    }

    pub fn blocks(&self) -> &[Block] {
        &self.blocks
    }

    pub fn construction(&self) -> &Construction {
        &self.construction
    }

    /// Party `i`'s coordinates into the encoded statement (Lean `coords`); empty for `party >= n`,
    /// which is outside the contract.
    pub fn coords(&self, party: usize) -> Vec<usize> {
        if party >= self.n {
            return vec![];
        }
        match self.construction {
            Construction::Striped => (0..self.d).map(|l| l * self.n + party).collect(),
            Construction::Cohort { k } => vec![party / k],
        }
    }

    /// Encoded statement (Lean `encodeStatement`).
    pub fn encode_statement(&self, msg: &[u8]) -> Vec<Gf256> {
        self.blocks
            .iter()
            .flat_map(|b| {
                let slice: Vec<Gf256> = msg
                    .iter()
                    .skip(b.off)
                    .take(b.k)
                    .map(|&v| Gf256(v))
                    .collect();
                rs::encode(&slice, b.len)
            })
            .collect()
    }

    /// Word party `i` authenticates, from an already encoded statement (Lean `word`).
    pub fn word_of(&self, encoded: &[Gf256], party: usize) -> Vec<u8> {
        self.coords(party)
            .into_iter()
            .map(|c| encoded.get(c).copied().unwrap_or_default().0)
            .collect()
    }

    /// Word party `i` authenticates (Lean `word`).
    pub fn word(&self, msg: &[u8], party: usize) -> Vec<u8> {
        self.word_of(&self.encode_statement(msg), party)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cohort_parameters() {
        assert!(Layout::cohort(93, 32).is_none());
        let l = Layout::cohort(200, 32).unwrap();
        assert_eq!(l.construction, Construction::Cohort { k: 2 });
        assert_eq!((l.f, l.d, l.blocks[0].len), (66, 1, 100));
        assert_eq!(l.coords(199), vec![99]);
        assert_eq!(
            Layout::cohort(284, 32).unwrap().construction,
            Construction::Cohort { k: 3 }
        );
    }

    #[test]
    fn striped_parameters() {
        assert!(Layout::striped(3, 8).is_none());
        assert!(Layout::striped(257, 8).is_none());
        assert!(Layout::striped(10, 0).is_none());
        assert!(Layout::striped(10, 1025).is_none());
        assert!(Layout::striped(10, 1024).is_some());
        let l = Layout::striped(10, 7).unwrap();
        assert_eq!((l.f, l.d), (3, 2));
        assert_eq!(
            l.blocks[1],
            Block {
                off: 4,
                k: 3,
                len: 10,
                base: 10
            }
        );
        assert_eq!(l.coords(4), vec![4, 14]);
    }

    #[test]
    fn out_of_range_parties_have_no_coordinates() {
        for l in [
            Layout::striped(10, 7).unwrap(),
            Layout::cohort(200, 32).unwrap(),
        ] {
            for party in [l.n, l.n + 1, usize::MAX] {
                assert!(l.coords(party).is_empty());
                assert!(l.word(&[0; 32], party).is_empty());
            }
        }
        assert!(Layout::cohort(usize::MAX, usize::MAX).is_none());
    }
}
