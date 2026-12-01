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

//! The wire forms of the DA messages.

pub mod proposal;
pub mod request;
pub mod v2;

use bytes::Bytes;

pub use self::v2::{Chunk, MalformedPacket, SignedHeaderMsg};
use super::chunk::ProposalEnvelope;

pub fn read_envelope(bytes: Bytes) -> Result<ProposalEnvelope, MalformedPacket> {
    let chunk = Chunk::read(bytes)?;
    Ok(ProposalEnvelope::from_chunk(chunk))
}

// one frame per chunk
pub fn write_envelope(envelope: &ProposalEnvelope) -> Vec<Bytes> {
    let mut frames = Vec::with_capacity(envelope.num_chunks());
    for (chunk_id, data) in envelope.chunk_data() {
        let frame = v2::write_chunk(envelope.header(), *chunk_id, data);
        frames.push(frame);
    }
    frames
}

#[cfg(test)]
mod tests {
    use super::{
        super::test_util::{context, group, proposal_chunks},
        *,
    };

    #[test]
    fn an_envelope_is_one_frame_per_chunk() {
        let (_, chunks) = proposal_chunks(&context(), 1);
        let envelope = group(&chunks[1..4]);

        let frames = write_envelope(&envelope);
        assert_eq!(frames.len(), 3);
        for (frame, chunk) in frames.into_iter().zip(&chunks[1..4]) {
            assert_eq!(frame, chunk.write());
            let single = ProposalEnvelope::from_chunk(chunk.clone());
            assert_eq!(read_envelope(frame), Ok(single));
        }
    }
}
