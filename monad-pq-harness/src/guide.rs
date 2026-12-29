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

use std::{collections::BTreeSet, fs, path::Path, time::Duration};

use crate::preset;

const CITATION: &str = "excerpt of ";
const ELIDED: &str = "// ...";
const PRESET: [(&str, Duration); 4] = [
    ("DELTA", preset::DELTA),
    ("SLOT_INTERVAL", preset::SLOT_INTERVAL),
    ("PROPOSE_LEAD", preset::PROPOSE_LEAD),
    ("GENESIS", preset::GENESIS),
];

fn crate_file(path: &str) -> String {
    let full = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    fs::read_to_string(&full).unwrap_or_else(|err| panic!("{}: {err}", full.display()))
}

fn builder_methods(source: &str) -> Vec<&str> {
    let mut methods = Vec::new();
    let mut inside = false;
    for line in source.lines() {
        match line {
            "impl Scenario {" => inside = true,
            "}" => inside = false,
            _ => {
                if let Some(signature) = line.strip_prefix("    pub fn ").filter(|_| inside) {
                    methods.extend(signature.split(['(', '<']).next());
                }
            }
        }
    }
    methods
}

struct Excerpt<'a> {
    path: &'a str,
    function: &'a str,
    lines: Vec<&'a str>,
}

fn excerpts(guide: &str) -> Vec<Excerpt<'_>> {
    let mut lines = guide.lines();
    let mut excerpts = Vec::new();
    while let Some(line) = lines.next() {
        let Some(cited) = line.strip_prefix(CITATION) else {
            continue;
        };
        let (path, function) = cited
            .rsplit_once("::")
            .unwrap_or_else(|| panic!("{line:?} cites no path::fn"));
        assert_eq!(
            lines.next(),
            Some("```rust"),
            "{line:?} is not above a rust block"
        );
        let body = lines.by_ref().take_while(|line| *line != "```").collect();
        excerpts.push(Excerpt {
            path,
            function,
            lines: body,
        });
    }
    excerpts
}

#[test]
fn every_scenario_builder_method_is_named_in_the_guide() {
    let guide = crate_file("GUIDE.md");
    let source = crate_file("src/scenario.rs");
    let methods = builder_methods(&source);
    assert!(methods.len() > 40, "found only {methods:?}");
    let unnamed: Vec<&str> = methods
        .into_iter()
        .filter(|name| {
            !guide.contains(&format!(".{name}(")) && !guide.contains(&format!("Scenario::{name}("))
        })
        .collect();
    assert!(unnamed.is_empty(), "GUIDE.md never names {unnamed:?}");
}

#[test]
fn every_guide_excerpt_cites_a_function_whose_file_holds_its_lines() {
    let guide = crate_file("GUIDE.md");
    let excerpts = excerpts(&guide);
    assert_eq!(
        excerpts.len(),
        guide.matches("```rust").count(),
        "every rust block in GUIDE.md follows an {CITATION:?} line"
    );
    for excerpt in excerpts {
        let source = crate_file(excerpt.path);
        let function = excerpt.function;
        assert!(
            [format!("fn {function}("), format!("fn {function}<")]
                .iter()
                .any(|declared| source.contains(declared)),
            "{} declares no fn {function}",
            excerpt.path
        );
        let lines: Vec<&str> = source.lines().map(str::trim).collect();
        for line in excerpt.lines.iter().map(|line| line.trim()) {
            assert!(
                line == ELIDED || lines.contains(&line),
                "{}::{function}: {line:?} is not in the file",
                excerpt.path
            );
        }
    }
}

fn named_millis(text: &str) -> Vec<(&str, u64)> {
    text.match_indices("` (")
        .filter_map(|(at, _)| {
            let name = text[..at].rsplit_once('`')?.1;
            let millis = text[at + 3..].split_once(" ms)")?.0.parse().ok()?;
            name.chars()
                .all(|c| c.is_ascii_uppercase() || c == '_')
                .then_some((name, millis))
        })
        .collect()
}

#[test]
fn the_protocol_facts_state_the_preset_numbers_their_consts_hold() {
    let guide = crate_file("GUIDE.md");
    let (_, facts) = guide
        .split_once("### Protocol facts")
        .expect("a Protocol facts section");
    let facts = facts.split_once("\n## ").map_or(facts, |(facts, _)| facts);
    let stated = named_millis(facts);
    let named: BTreeSet<&str> = stated.iter().map(|(name, _)| *name).collect();
    let consts: BTreeSet<&str> = PRESET.iter().map(|(name, _)| *name).collect();
    assert_eq!(named, consts, "{stated:?}");
    for (name, millis) in stated {
        let (_, value) = PRESET
            .iter()
            .find(|(preset, _)| *preset == name)
            .expect("named");
        assert_eq!(
            Duration::from_millis(millis),
            *value,
            "GUIDE.md says `{name}` ({millis} ms)"
        );
    }
}
