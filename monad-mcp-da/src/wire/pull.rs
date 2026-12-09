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

//! RLP layout of a pull: [scope, pid, signed_header, mine, yours]. A subset
//! of chunks is [0] for none, [1] for all, or [2, [chunk_id, ...]] with the
//! ids in rising order.

use std::collections::BTreeSet;

use alloy_rlp::{Decodable, Encodable};

use super::super::{
    chunk::WireChunkId,
    message::{ChunksSubset, Pull},
    types::{ProposalId, ProposalScope},
};

const NONE: u8 = 0;
const ALL: u8 = 1;
const NARROWED: u8 = 2;

impl ChunksSubset {
    fn fields<T>(&self, of: impl FnOnce(&[&dyn Encodable]) -> T) -> T {
        match self {
            Self::None => of(&[&NONE]),
            Self::All => of(&[&ALL]),
            Self::Narrowed(ids) => {
                let ids: Vec<WireChunkId> = ids.iter().copied().collect();
                of(&[&NARROWED, &ids])
            }
        }
    }
}

impl Encodable for ChunksSubset {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        self.fields(|fields| alloy_rlp::encode_list::<_, dyn Encodable>(fields, out));
    }

    fn length(&self) -> usize {
        self.fields(|fields| alloy_rlp::list_length::<_, dyn Encodable>(fields))
    }
}

impl Decodable for ChunksSubset {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let subset = match u8::decode(&mut payload)? {
            NONE => Self::None,
            ALL => Self::All,
            NARROWED => {
                let ids = Vec::<WireChunkId>::decode(&mut payload)?;
                // a selection has one encoding, and None is the empty one
                let rising = ids.windows(2).all(|pair| pair[0] < pair[1]);
                if ids.is_empty() || !rising {
                    return Err(alloy_rlp::Error::Custom("chunk ids empty or not rising"));
                }
                Self::Narrowed(BTreeSet::from_iter(ids))
            }
            _ => return Err(alloy_rlp::Error::Custom("unknown ChunksSubset tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(subset)
    }
}

impl Pull {
    fn fields(&self) -> [&dyn Encodable; 5] {
        [
            &self.scope,
            &self.pid,
            &self.signed_header,
            &self.mine,
            &self.yours,
        ]
    }
}

impl Encodable for Pull {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        alloy_rlp::encode_list::<_, dyn Encodable>(&self.fields(), out);
    }

    fn length(&self) -> usize {
        alloy_rlp::list_length::<_, dyn Encodable>(&self.fields())
    }
}

impl Decodable for Pull {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let pull = Self {
            scope: ProposalScope::decode(&mut payload)?,
            pid: ProposalId::decode(&mut payload)?,
            signed_header: bool::decode(&mut payload)?,
            mine: ChunksSubset::decode(&mut payload)?,
            yours: ChunksSubset::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        if !pull.is_well_formed() {
            return Err(alloy_rlp::Error::Custom("pull for nothing or for too much"));
        }
        Ok(pull)
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{
        super::{
            super::{
                test_util::{context, proposal_chunks},
                types::{Lane, Slot},
            },
            v2::FRAME_LEN,
        },
        *,
    };

    fn pull(signed_header: bool, mine: ChunksSubset, yours: ChunksSubset) -> Pull {
        Pull {
            scope: ProposalScope::new(Slot(7), Lane::new_unchecked(3)),
            pid: proposal_chunks(&context(), 9).0.pid(),
            signed_header,
            mine,
            yours,
        }
    }

    fn ids<const N: usize>(ids: [WireChunkId; N]) -> ChunksSubset {
        ChunksSubset::Narrowed(BTreeSet::from(ids))
    }

    #[test]
    fn roundtrips_and_rejects_framing_errors() {
        let header = pull(true, ChunksSubset::None, ChunksSubset::None);
        let all = pull(false, ChunksSubset::All, ChunksSubset::All);
        let narrowed = pull(true, ids([2, 5, 300]), ids([7]));
        for original in [header, all, narrowed] {
            let bytes = Bytes::from(alloy_rlp::encode(&original));
            assert_eq!(bytes.len(), original.length());
            assert_eq!(alloy_rlp::decode_exact::<Pull>(&bytes).unwrap(), original);

            for end in 0..bytes.len() {
                assert!(alloy_rlp::decode_exact::<Pull>(&bytes.slice(..end)).is_err());
            }
            let mut extra = bytes.to_vec();
            extra.push(0);
            assert!(alloy_rlp::decode_exact::<Pull>(&Bytes::from(extra)).is_err());
        }
    }

    #[test]
    fn a_selection_has_one_encoding() {
        let decode = |bytes: &[u8]| ChunksSubset::decode(&mut &bytes[..]);
        // the tag 0 is the empty string
        assert_eq!(decode(&[0xc1, 0x80]), Ok(ChunksSubset::None));
        assert_eq!(decode(&[0xc3, NARROWED, 0xc1, 5]), Ok(ids([5])));
        assert_eq!(decode(&[0xc4, NARROWED, 0xc2, 5, 9]), Ok(ids([5, 9])));

        // empty, repeated and falling ids
        assert!(decode(&[0xc2, NARROWED, 0xc0]).is_err());
        assert!(decode(&[0xc4, NARROWED, 0xc2, 5, 5]).is_err());
        assert!(decode(&[0xc4, NARROWED, 0xc2, 9, 5]).is_err());
        assert!(decode(&[0xc1, 7]).is_err());
    }

    #[test]
    fn a_pull_that_fails_the_static_check_does_not_decode() {
        let decode = |pull: &Pull| alloy_rlp::decode_exact::<Pull>(alloy_rlp::encode(pull));

        let nothing = pull(false, ChunksSubset::None, ChunksSubset::None);
        assert!(decode(&nothing).is_err());

        let max = Pull::MAX_CHUNK_IDS as WireChunkId;
        let most = pull(false, ChunksSubset::Narrowed((0..max).collect()), ids([]));
        assert!(decode(&most).is_err());
    }

    #[test]
    fn the_largest_pull_fits_one_frame() {
        // the ids with the longest encoding
        let max = Pull::MAX_CHUNK_IDS as WireChunkId;
        let highest = WireChunkId::MAX - max..WireChunkId::MAX;
        let largest = Pull {
            scope: ProposalScope::new(Slot(u64::MAX), Lane::new_unchecked(3)),
            ..pull(
                true,
                ChunksSubset::Narrowed(highest.collect()),
                ChunksSubset::All,
            )
        };
        assert!(largest.is_well_formed());
        assert!(largest.length() <= FRAME_LEN);
    }
}
