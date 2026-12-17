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

//! Finalized slots into the on-disk ledger, on a thread of their own so
//! disk writes never stall the node's event loop.

#[cfg(feature = "harness_seams")]
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::{path::Path, sync::mpsc, thread};

use monad_mcp_ledger::{
    CommittedLane, FinalizationPath, LanePid, LedgerError, LedgerWriter, NewBlock, NewLane,
};

use crate::{election::ProposerSet, epoch::EpochHandle, finalization::FinalizedSlot, logging};

// the block the writer stores for a finalized slot; `proposers` is the
// slot's schedule, None if it could not be queried
pub fn new_block(finalized: &FinalizedSlot, proposers: Option<&ProposerSet>) -> NewBlock {
    let pids = finalization_pids(finalized);
    let lanes = finalized
        .proposals
        .indices()
        .zip(pids)
        .zip(finalized.proposals.clone())
        .map(|((lane, pid), payload)| NewLane {
            proposer: proposers.and_then(|set| set.proposer(lane)).map(u64::from),
            committed: pid
                .zip(payload)
                .map(|(pid, payload)| CommittedLane { pid, payload }),
        })
        .collect();
    NewBlock {
        slot: finalized.slot.0,
        deadline_ns: finalized.deadline.map(|deadline| deadline.as_nanos()),
        finalized_at_ns: finalized.at.as_nanos(),
        path: finalized.finalization.path(),
        // demo(tx-timeline)
        fast_block_at_ns: fast_block_at_ns(finalized.finalization.path(), finalized.fast_block_at),
        // demo(tx-timeline)
        lane_decoded_at_ns: finalized
            .lane_decoded_at
            .iter()
            .map(|at| at.map(|at| at.as_nanos()))
            .collect(),
        lanes,
        proof: alloy_rlp::encode(finalized.finalization.certificate_message()).into(),
    }
}

// demo(tx-timeline): only on the fast path is the formed fast block the one finalized
fn fast_block_at_ns(
    path: FinalizationPath,
    at: Option<monad_mcp_common::Timestamp>,
) -> Option<u128> {
    at.filter(|_| path == FinalizationPath::Fast)
        .map(|at| at.as_nanos())
}

fn finalization_pids(finalized: &FinalizedSlot) -> Vec<Option<LanePid>> {
    finalized
        .finalization
        .pids()
        .into_iter()
        .map(|pid| pid.map(|pid| *pid.as_bytes()))
        .collect()
}

// the block line of the log: one char per lane, + committed or
// - not, green on the fast path and yellow on the fallback path
pub fn log_finalized(finalized: &FinalizedSlot) {
    let mut shape = String::new();
    let pids = finalized.finalization.pids();
    for ((j, pid), proposal) in pids.into_indexed_iter().zip(finalized.proposals.as_ref()) {
        shape.push(if pid.is_some() { '+' } else { '-' });
        let Some(message) = proposal else {
            continue;
        };
        tracing::debug!(
            slot = finalized.slot.0,
            j = usize::from(j),
            ?pid,
            len = message.len(),
            "committed"
        );
    }
    let color = match finalized.finalization.path() {
        FinalizationPath::Fast => logging::GREEN,
        FinalizationPath::Fallback => logging::YELLOW,
    };
    let block = logging::paint(color, &shape);
    tracing::info!(
        slot = finalized.slot.0,
        block = %block,
        at = finalized.at.as_nanos(),
        "finalized"
    );
}

// hands blocks to the writer thread, which exits once this is dropped
pub struct LedgerSink {
    blocks: mpsc::SyncSender<NewBlock>,
    dropped: u64,
    #[cfg(feature = "harness_seams")]
    writer_crash: Option<WriterCrash>,
}

#[cfg(feature = "harness_seams")]
pub struct WriterCrash {
    crashed: Arc<AtomicBool>,
    writer: thread::JoinHandle<()>,
}

#[cfg(feature = "harness_seams")]
impl WriterCrash {
    pub fn crash(&self) {
        self.crashed.store(true, Ordering::Relaxed);
    }

    pub fn join(self) -> thread::Result<()> {
        self.writer.join()
    }
}

impl LedgerSink {
    // blocks queued for the writer; past this a slow disk drops blocks
    // rather than growing the queue until the node runs out of memory
    pub const QUEUE_BLOCKS: usize = 256;

    // opens the ledger here, so a bad directory fails node startup
    pub fn spawn(ledger_dir: impl AsRef<Path>) -> Result<Self, LedgerError> {
        Self::spawn_with(LedgerWriter::open(ledger_dir)?, Self::QUEUE_BLOCKS, write)
    }

    fn spawn_with(
        writer: LedgerWriter,
        queue_blocks: usize,
        write: impl Fn(&LedgerWriter, &NewBlock) + Send + 'static,
    ) -> Result<Self, LedgerError> {
        let blocks_dir = writer.blocks_dir().to_path_buf();
        tracing::info!(dir = %blocks_dir.display(), "ledger opened");
        let (blocks, received) = mpsc::sync_channel::<NewBlock>(queue_blocks);
        let span = tracing::Span::current();
        #[cfg(feature = "harness_seams")]
        let crashed = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "harness_seams")]
        let writer_crashed = crashed.clone();
        let writer_thread = thread::Builder::new()
            .name("ledger-writer".into())
            .spawn(move || {
                let _entered = span.enter();
                for block in received {
                    #[cfg(feature = "harness_seams")]
                    if writer_crashed.load(Ordering::Relaxed) {
                        break;
                    }
                    write(&writer, &block);
                }
            })
            .map_err(|source| LedgerError::Io {
                op: "spawn writer for",
                path: blocks_dir,
                source,
            })?;
        #[cfg(not(feature = "harness_seams"))]
        drop(writer_thread);
        Ok(Self {
            blocks,
            dropped: 0,
            #[cfg(feature = "harness_seams")]
            writer_crash: Some(WriterCrash {
                crashed,
                writer: writer_thread,
            }),
        })
    }

    #[cfg(feature = "harness_seams")]
    pub fn take_writer_crash(&mut self) -> Option<WriterCrash> {
        self.writer_crash.take()
    }

    // never blocks the caller on disk; a block the writer has no room for
    // leaves a gap in the ledger
    pub fn write(&mut self, block: NewBlock) {
        let slot = block.slot;
        let reason = match self.blocks.try_send(block) {
            Ok(()) => return,
            Err(mpsc::TrySendError::Full(_)) => "ledger writer is behind",
            Err(mpsc::TrySendError::Disconnected(_)) => "ledger writer is gone",
        };
        self.dropped += 1;
        tracing::error!(slot, dropped = self.dropped, "{reason}, block dropped");
    }

    pub fn dropped(&self) -> u64 {
        self.dropped
    }
}

fn write(writer: &LedgerWriter, block: &NewBlock) {
    match writer.write(block) {
        Ok(meta) => tracing::debug!(
            slot = meta.slot,
            txs = meta.tx_count(),
            "ledger block written"
        ),
        // a restart over a kept ledger finalizes the stored slots again
        Err(LedgerError::Exists(slot)) => tracing::info!(slot, "ledger block already stored"),
        Err(error) => tracing::error!(slot = block.slot, %error, "ledger write failed"),
    }
}

// what the node does with each finalized slot: log it, then store it
pub struct Recorder {
    epoch_handle: EpochHandle,
    sink: LedgerSink,
}

impl Recorder {
    pub fn new(epoch_handle: EpochHandle, sink: LedgerSink) -> Self {
        Self { epoch_handle, sink }
    }

    pub fn record(&mut self, finalized: FinalizedSlot) {
        log_finalized(&finalized);
        let proposers = self.epoch_handle.proposers_at(finalized.slot).ok();
        if proposers.is_none() {
            tracing::warn!(slot = finalized.slot.0, "no proposers for the ledger");
        }
        self.sink.write(new_block(&finalized, proposers.as_ref()));
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use monad_mcp_ledger::LedgerReader;

    use super::*;

    fn block(slot: u64) -> NewBlock {
        NewBlock {
            slot,
            deadline_ns: None,
            finalized_at_ns: 0,
            path: FinalizationPath::Fast,
            fast_block_at_ns: None,     // demo(tx-timeline)
            lane_decoded_at_ns: vec![], // demo(tx-timeline)
            lanes: vec![NewLane {
                proposer: None,
                committed: None,
            }],
            proof: Default::default(),
        }
    }

    // demo(tx-timeline)
    #[test]
    fn the_fast_block_time_is_kept_on_the_fast_path_only() {
        let at = monad_mcp_common::Timestamp::from_millis(7);
        assert_eq!(
            fast_block_at_ns(FinalizationPath::Fast, Some(at)),
            Some(at.as_nanos())
        );
        assert_eq!(fast_block_at_ns(FinalizationPath::Fallback, Some(at)), None);
        assert_eq!(fast_block_at_ns(FinalizationPath::Fast, None), None);
    }

    #[test]
    fn a_stalled_writer_drops_blocks_instead_of_queueing_them() {
        let dir = tempfile::tempdir().unwrap();
        let (started, on_start) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let mut sink = LedgerSink::spawn_with(
            LedgerWriter::open(dir.path()).unwrap(),
            2,
            move |writer, block| {
                started.send(block.slot).unwrap();
                gate.lock().unwrap().recv().unwrap();
                write(writer, block);
            },
        )
        .unwrap();

        sink.write(block(1));
        assert_eq!(on_start.recv_timeout(Duration::from_secs(5)), Ok(1));
        // the writer holds slot 1, the queue takes two more
        for slot in 2..=5 {
            sink.write(block(slot));
        }
        assert_eq!(sink.dropped(), 2);

        for _ in 0..3 {
            release.send(()).unwrap();
        }
        drop(sink);
        for slot in [2, 3] {
            assert_eq!(on_start.recv_timeout(Duration::from_secs(5)), Ok(slot));
        }
        // the writer exits once the sink is gone and its queue drained
        assert_eq!(
            on_start.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Disconnected)
        );
        assert_eq!(LedgerReader::new(dir.path()).scan().unwrap(), vec![1, 2, 3]);
    }

    #[cfg(feature = "harness_seams")]
    #[test]
    fn a_crashed_writer_discards_its_queue_and_joins() {
        let dir = tempfile::tempdir().unwrap();
        let (started, on_start) = mpsc::channel();
        let (release, gate) = mpsc::channel::<()>();
        let gate = Mutex::new(gate);
        let mut sink = LedgerSink::spawn_with(
            LedgerWriter::open(dir.path()).unwrap(),
            4,
            move |writer, block| {
                started.send(block.slot).unwrap();
                gate.lock().unwrap().recv().unwrap();
                write(writer, block);
            },
        )
        .unwrap();
        let writer_crash = sink.take_writer_crash().unwrap();

        sink.write(block(1));
        assert_eq!(on_start.recv_timeout(Duration::from_secs(5)), Ok(1));
        for slot in 2..=4 {
            sink.write(block(slot));
        }

        writer_crash.crash();
        drop(sink);
        release.send(()).unwrap();
        writer_crash.join().unwrap();
        assert_eq!(on_start.try_recv(), Err(mpsc::TryRecvError::Disconnected));
        assert_eq!(LedgerReader::new(dir.path()).scan().unwrap(), vec![1]);
    }
}
