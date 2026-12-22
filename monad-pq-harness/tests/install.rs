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

use monad_pq_api::Slot;
use monad_pq_harness::observe::{Observed, RunLog, install};

#[test]
fn install_sets_the_global_layer_once_across_threads() {
    let installed: Vec<bool> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4).map(|_| scope.spawn(install)).collect();
        threads
            .into_iter()
            .map(|thread| thread.join().expect("joined"))
            .collect()
    });
    assert_eq!(installed, [true; 4]);
    let run = RunLog::register(1);
    std::thread::spawn({
        let span = run.span();
        move || {
            let _run = span.entered();
            tracing::info_span!("node", id = 0_u64).in_scope(|| {
                tracing::warn!(
                    slot = 7,
                    "state sync: applying a quorum-voted state and anchoring Chain Sync"
                );
            });
        }
    })
    .join()
    .expect("joined");
    assert_eq!(run.take_observed(0), [Observed::Anchored { slot: Slot(7) }]);
}
