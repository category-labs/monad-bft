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

//! The scenario entry point and its env-var contract with the runner.

use std::{env, ffi::OsStr, fs::OpenOptions, io::Write, thread};

use serde::Serialize;

pub const DESCRIBE_ENV: &str = "PQ_HARNESS_DESCRIBE";
pub const CHILD_ENV: &str = "PQ_HARNESS_CHILD";

pub struct Scenario {
    nodes: u64,
    body: Box<dyn FnOnce()>,
}

impl Scenario {
    pub fn sim(nodes: u64, body: impl FnOnce() + 'static) -> Self {
        Self {
            nodes,
            body: Box::new(body),
        }
    }

    pub fn needs(&self) -> Needs {
        Needs { nodes: self.nodes }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Needs {
    pub nodes: u64,
}

#[derive(Serialize)]
struct Description<'a> {
    test: &'a str,
    needs: Needs,
}

pub fn run(scenario: Scenario) {
    let test = current_test();
    if let Some(spec) = env::var_os(CHILD_ENV) {
        panic!("{CHILD_ENV}={spec:?} in {test}: hosted children are not implemented");
    }
    if let Some(path) = env::var_os(DESCRIBE_ENV) {
        describe(&path, &test, scenario.needs());
        return;
    }
    (scenario.body)();
}

fn current_test() -> String {
    match thread::current().name() {
        Some(name) if name != "main" => name.to_owned(),
        _ => panic!("a scenario runs on a libtest test thread, which is named after the test"),
    }
}

fn describe(path: &OsStr, test: &str, needs: Needs) {
    let mut line =
        serde_json::to_string(&Description { test, needs }).expect("a description serializes");
    line.push('\n');
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(line.as_bytes()))
        .unwrap_or_else(|err| panic!("{DESCRIBE_ENV}={path:?}: {err}"));
}
