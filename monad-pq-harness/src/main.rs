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

//! `pq-spike clean|ii15|iii9 [flags]`: one run, its summary as JSON on
//! stdout. `pq-spike child <spec>` is the hosted node.

mod scenarios;

use std::path::PathBuf;

use monad_pq_harness::{child, inproc::Mode, procfs, run::RunOpts};

struct Args {
    rest: Vec<String>,
}

impl Args {
    fn flag(&self, name: &str) -> bool {
        self.rest.iter().any(|a| a == name)
    }

    fn value<T: std::str::FromStr>(&self, name: &str, default: T) -> T {
        self.rest
            .iter()
            .position(|a| a == name)
            .and_then(|i| self.rest.get(i + 1))
            .and_then(|v| v.parse().ok())
            .unwrap_or(default)
    }

    fn opts(&self, label: &str, n: usize, slots: u64) -> RunOpts {
        let n = self.value("--n", n);
        RunOpts {
            label: label.to_string(),
            n,
            slots: self.value("--slots", slots),
            ml_dsa: !self.flag("--stub"),
            direct: self.flag("--direct"),
            in_process: self.flag("--in-process").then(|| {
                if self.flag("--per-node-rt") {
                    Mode::PerNode
                } else {
                    Mode::Shared {
                        workers: self.value("--workers", procfs::cores()),
                    }
                }
            }),
            node_workers: self
                .rest
                .iter()
                .any(|a| a == "--node-workers")
                .then(|| self.value("--node-workers", 0)),
            rule: None,
            genesis_lead_ms: self.value("--genesis-lead-ms", 300.max(6 * n as u64)),
            out: self.value("--out", std::env::temp_dir().join("pq-spike")),
            keep: self.flag("--keep"),
            fail_writes: None,
            repeater: self.rest.iter().any(|a| a == "--repeater-ms").then(|| {
                (
                    self.value("--repeater-ms", 200),
                    self.value("--cert-retention", 50),
                )
            }),
        }
    }
}

fn main() {
    let mut argv = std::env::args().skip(1);
    let command = argv.next().unwrap_or_default();
    let args = Args {
        rest: argv.collect(),
    };
    let result = match command.as_str() {
        "child" => child::main(args.rest.first().map_or("", String::as_str)).map(|()| None),
        "clean" => scenarios::clean::run(args.opts("clean", 4, 80)).map(Some),
        "ii15" => scenarios::ii15::run(args.opts("ii15", 4, 80)).map(Some),
        "iii9" => scenarios::iii9::run(args.opts("iii9", 4, 120), args.value("--kill-slot", 30), args.flag("--keep-marker")).map(Some),
        "disk" => scenarios::disk::run(args.opts("disk", 4, 80), args.value("--fail-slot", 30), args.value("--shim", PathBuf::new())).map(Some),
        _ => Err("usage: pq-spike clean|ii15|iii9|disk [--n N] [--slots S] [--direct | --in-process [--workers W | --per-node-rt]] [--node-workers K] [--stub] [--repeater-ms MS [--cert-retention R]] [--keep] [--out DIR]".into()),
    };
    match result {
        Ok(Some(summary)) => println!("{}", serde_json::to_string_pretty(&summary).expect("json")),
        Ok(None) => {}
        Err(error) => {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
    }
}
