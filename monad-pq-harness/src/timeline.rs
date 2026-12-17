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

//! One JSONL event log per run, every event stamped with harness-true time:
//! ms since the run started and unix ns.

use std::{
    fs::File,
    io::{self, BufWriter, Write as _},
    path::Path,
    sync::Mutex,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};

pub struct Timeline {
    start: Instant,
    out: Mutex<BufWriter<File>>,
}

pub fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("past 1970")
        .as_nanos()
}

impl Timeline {
    pub fn create(path: &Path) -> io::Result<Self> {
        Ok(Self {
            start: Instant::now(),
            out: Mutex::new(BufWriter::new(File::create(path)?)),
        })
    }

    pub fn ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1e3
    }

    pub fn record(&self, source: &str, mut event: Value) -> Value {
        if let Value::Object(map) = &mut event {
            map.insert("t_ms".into(), json!(self.ms()));
            map.insert("unix_ns".into(), json!(unix_nanos().to_string()));
            map.insert("src".into(), json!(source));
        }
        let mut out = self.out.lock().expect("timeline lock");
        let _ = serde_json::to_writer(&mut *out, &event);
        let _ = out.write_all(b"\n");
        event
    }

    pub fn flush(&self) {
        let _ = self.out.lock().expect("timeline lock").flush();
    }
}
