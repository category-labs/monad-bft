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

//! The suite's parameters, from environment variables (see README.md).

use std::{path::PathBuf, str::FromStr};

use monad_pq_node::config::SignatureKind;

// the network every scenario runs on; EVAL_NETWORK
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkKind {
    // validators placed over the ten public-internet regions by weight
    // (`global`, the default)
    Global,
    // the 8 measured mcp_test hosts (`mcp_testnet`), for comparison with
    // the deployment
    McpTestnet,
    // one constant latency on every link (`lan`): a fast smoke test only
    Lan,
}

impl NetworkKind {
    pub fn name(self) -> &'static str {
        match self {
            NetworkKind::Global => "global",
            NetworkKind::McpTestnet => "mcp_testnet",
            NetworkKind::Lan => "lan",
        }
    }

    // Δ: the global table's longest one-way delay (SGP-SAO, 187.5 ms) plus
    // last miles and jitter stays below 200; the mcp_test deployment runs
    // 150 (its longest is 119); the smoke test's 50
    fn default_delta_ms(self) -> u64 {
        match self {
            NetworkKind::Global => 200,
            NetworkKind::McpTestnet => 150,
            NetworkKind::Lan => 50,
        }
    }
}

// the region weights of the global network; EVAL_WEIGHTS
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Weights {
    // Europe 45 %, North America 40 %, edge 15 % (`eu_na_heavy`, default)
    EuNaHeavy,
    // the table's illustrative weights, 42 / 31 / 27 % (`illustrative`)
    Illustrative,
}

impl Weights {
    pub fn name(self) -> &'static str {
        match self {
            Weights::EuNaHeavy => "eu_na_heavy",
            Weights::Illustrative => "illustrative",
        }
    }
}

// how stall and cut-off groups are chosen; EVAL_SPLIT
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Split {
    // by geography (`geo`, default): a stall cuts the validators in table
    // region order (Europe, North America, edge) into halves; a cut-off
    // takes the f most remote validators, whole regions first
    Geo,
    // by validator index (`index`): halves 0..n/2 and n/2..n; the last f
    Index,
}

impl Split {
    pub fn name(self) -> &'static str {
        match self {
            Split::Geo => "geo",
            Split::Index => "index",
        }
    }
}

// how the validator keys are grouped into operators; EVAL_OPERATORS. The
// protocol counts validators, not stake, so an operator with a larger stake
// runs several keys; the keys of an operator share its uplink
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operators {
    // every key is its own operator (unset)
    Single,
    // `zipf:<percent>`: the largest operator holds that share of the keys
    // (rounded down, at least one), operator i (from 1) holds that count
    // divided by i, rounded, and at least one key, until the keys run out
    Zipf(u64),
    // `28,14,9`: these key counts, largest first; every other key is its
    // own operator
    Sizes(Vec<u64>),
}

impl Operators {
    fn parse(value: &str) -> Self {
        if let Some(percent) = value.strip_prefix("zipf:") {
            let percent: u64 = percent
                .trim()
                .parse()
                .expect("EVAL_OPERATORS=zipf:<percent>");
            assert!((1..=33).contains(&percent), "EVAL_OPERATORS: 1 to 33 %");
            return Operators::Zipf(percent);
        }
        let sizes: Vec<u64> = value
            .split(',')
            .map(|item| item.trim().parse().expect("EVAL_OPERATORS: key counts"))
            .collect();
        assert!(
            sizes.iter().all(|&keys| keys > 0),
            "EVAL_OPERATORS: positive key counts"
        );
        Operators::Sizes(sizes)
    }

    // the key count of every operator over `n` keys, largest first
    pub fn sizes(&self, n: u64) -> Vec<u64> {
        let mut sizes: Vec<u64> = match self {
            Operators::Single => Vec::new(),
            Operators::Zipf(percent) => {
                let top = (n * percent / 100).max(1);
                let mut sizes = Vec::new();
                let mut left = n;
                for rank in 1.. {
                    let keys = ((top as f64 / rank as f64).round() as u64).max(1);
                    if keys == 1 || left == 0 {
                        break;
                    }
                    let keys = keys.min(left);
                    sizes.push(keys);
                    left -= keys;
                }
                sizes
            }
            Operators::Sizes(sizes) => sizes.clone(),
        };
        let held: u64 = sizes.iter().sum();
        assert!(held <= n, "EVAL_OPERATORS: {held} keys of {n}");
        sizes.sort_by(|a, b| b.cmp(a));
        sizes.extend(std::iter::repeat_n(1, (n - held) as usize));
        sizes
    }
}

// which validators S5 cuts off; EVAL_CUTOFF
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Cutoff {
    // the f most remote (`remote`, default; see EVAL_SPLIT)
    Remote,
    // every key of the largest operator (`operator`): the outage of one
    // large validator
    Operator,
    // every validator in these regions (`regions:SGP+TYO+SYD`, the labels
    // of the network's table): a regional outage
    Regions(Vec<String>),
}

impl Cutoff {
    fn parse(value: &str) -> Self {
        match value {
            "remote" => Cutoff::Remote,
            "operator" => Cutoff::Operator,
            other => match other.strip_prefix("regions:") {
                Some(regions) => {
                    Cutoff::Regions(regions.split('+').map(|r| r.trim().to_string()).collect())
                }
                None => panic!("EVAL_CUTOFF={other}: remote, operator or regions:<A+B>"),
            },
        }
    }

    // the tail of the variant name; none for the default
    pub fn suffix(&self) -> String {
        match self {
            Cutoff::Remote => String::new(),
            Cutoff::Operator => String::from("-operator"),
            Cutoff::Regions(regions) => format!("-{}", regions.join("+")),
        }
    }
}

// without MCP_SIM_THREADS, runs of this many validators or more use the
// parallel engine
pub const PARALLEL_FROM_N: u64 = 32;

pub struct Params {
    // validators; EVAL_N
    pub n: u64,
    // one run per seed; EVAL_SEEDS, comma separated
    pub seeds: Vec<u64>,
    // measured slots of the steady-state scenarios; EVAL_SLOTS
    pub slots: u64,
    // slots measured after a heal; EVAL_POST_SLOTS
    pub post_slots: u64,
    pub sig: SignatureKind,
    // EVAL_NETWORK: global (default), mcp_testnet, lan
    pub network: NetworkKind,
    // EVAL_WEIGHTS (global): eu_na_heavy (default), illustrative
    pub weights: Weights,
    // per-message jitter, uniform in [0, this]; EVAL_JITTER_MS, default 3
    pub jitter_ms: f64,
    // the uplink of every validator, Mbit/s (0: unlimited); EVAL_UPLINK_MBPS,
    // default 1000; lan: unlimited
    pub uplink_mbps: u64,
    // clock offsets, normal(0, sigma) per validator; EVAL_SKEW_MS, default 4
    pub skew_ms: f64,
    // EVAL_SPLIT: geo (default), index
    pub split: Split,
    // EVAL_DELTA_MS (default by network: 200 global, 150 mcp_testnet, 50
    // lan) / EVAL_TAU_MS
    pub delta_ms: u64,
    pub tau_ms: u64,
    // one-way latency of the lan smoke test; EVAL_LAN_MS
    pub lan_ms: u64,
    // a slot is on time if every correct node finalized it within this
    // of its deadline; EVAL_ON_TIME_MS, default 4Δ
    pub on_time_ms: Option<u64>,
    // stall / cut-off lengths in slots; EVAL_STALL_K, EVAL_HEAVY_STALL_K
    pub stall_k: Vec<u64>,
    pub heavy_stall_k: Vec<u64>,
    // validator counts of S9; EVAL_SCALE_N, EVAL_HEAVY_SCALE_N
    pub scale_n: Vec<u64>,
    pub heavy_scale_n: Vec<u64>,
    // JSONL output directory; EVAL_OUT (none: stdout only)
    pub out: Option<PathBuf>,
    // the label every record carries, e.g. "baseline"; EVAL_LABEL
    pub label: String,
    // S3 loss rates in percent, fractions allowed (0.1); EVAL_LOSS, default
    // 1,10
    pub losses: Vec<f64>,
    // the heal (S4, S5) and the boots (S8) this far after their slot
    // deadline, off the slot grid; EVAL_HEAL_OFFSET_MS, default 0
    pub heal_offset_ms: u64,
    // a `warmup` checkpoint at this slot's deadline and a `measured` one at
    // the last measured deadline, for steady-state rates without the
    // start-up and the tail; EVAL_WARMUP_SLOTS (unset: neither)
    pub warmup_slots: Option<u64>,
    // after a heal, step the run this much virtual time at a time until
    // every correct node holds the backlog, with checkpoints `caught-up-header`
    // and `caught-up`; EVAL_CATCHUP_STEP_MS (unset: off)
    pub catchup_step_ms: Option<u64>,
    // with it, a `catch-up-step` checkpoint at each step; EVAL_CATCHUP_TRACE=1
    pub catchup_trace: bool,
    // the seal lead of every scenario (default Δ); EVAL_L_MS
    pub seal_lead_ms: Option<u64>,
    // the engine: MCP_SIM_THREADS=0 sequential, =k the parallel engine on k
    // threads; unset: parallel on the default pool from PARALLEL_FROM_N
    // validators on, else sequential. Results do not depend on it.
    pub threads: Option<usize>,
    // [repeater] interval and certificate_retention (runtimes that repeat);
    // EVAL_REPEATER_MS, EVAL_CERT_RETENTION
    pub repeater_ms: Option<u64>,
    pub cert_retention: Option<u64>,
    // every occupied lane carries a proposal of exactly this many bytes
    // (unset: random payloads of at most 2 000 bytes); EVAL_PAYLOAD_BYTES
    pub payload_bytes: Option<usize>,
    // EVAL_OPERATORS: unset, zipf:<percent> or key counts
    pub operators: Operators,
    // the uplink of an operator with more than `operator_base_keys` keys,
    // Mbit/s (the others have `uplink_mbps`); an operator's uplink is
    // divided evenly among its keys. EVAL_OPERATOR_UPLINK_MBPS, default
    // 10 000; EVAL_OPERATOR_BASE_KEYS, default 2
    pub operator_uplink_mbps: u64,
    pub operator_base_keys: u64,
    // EVAL_CUTOFF: remote (default), operator, regions:<A+B>
    pub cutoff: Cutoff,
    // a `sample` checkpoint every this many ms of virtual time, with the
    // bytes each validator sent so far: traffic over time and its peaks;
    // EVAL_SAMPLE_MS (unset: none)
    pub sample_ms: Option<u64>,
}

fn optional<T: FromStr>(name: &str) -> Option<T> {
    let value = std::env::var(name).ok().filter(|value| !value.is_empty())?;
    let parsed = value.trim().parse();
    Some(parsed.unwrap_or_else(|_| panic!("{name}={value} does not parse")))
}

fn var<T: FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => value
            .trim()
            .parse()
            .unwrap_or_else(|_| panic!("{name}={value} does not parse")),
        _ => default,
    }
}

fn list(name: &str, default: &[u64]) -> Vec<u64> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => value
            .split(',')
            .map(|item| {
                let item = item.trim();
                match item.strip_prefix("0x") {
                    Some(hex) => u64::from_str_radix(hex, 16),
                    None => item.parse(),
                }
                .unwrap_or_else(|_| panic!("{name}: {item} does not parse"))
            })
            .collect(),
        _ => default.to_vec(),
    }
}

fn percentages(name: &str, default: &[f64]) -> Vec<f64> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => value
            .split(',')
            .map(|item| {
                let item = item.trim();
                let percent: f64 = item
                    .parse()
                    .unwrap_or_else(|_| panic!("{name}: {item} does not parse"));
                assert!((0.0..=100.0).contains(&percent), "{name}: {item} %");
                percent
            })
            .collect(),
        _ => default.to_vec(),
    }
}

pub fn sig_name(sig: SignatureKind) -> &'static str {
    match sig {
        SignatureKind::Stub => "stub",
        SignatureKind::MlDsa44 => "ml-dsa-44",
    }
}

impl Params {
    pub fn from_env() -> Self {
        let sig = match var("EVAL_SIG", String::from("stub")).as_str() {
            "stub" => SignatureKind::Stub,
            "ml-dsa-44" | "mldsa" | "ml-dsa" => SignatureKind::MlDsa44,
            other => panic!("EVAL_SIG={other}: stub or ml-dsa-44"),
        };
        let on_time_ms = std::env::var("EVAL_ON_TIME_MS")
            .ok()
            .map(|ms| ms.parse().expect("EVAL_ON_TIME_MS"));
        let network = match var("EVAL_NETWORK", String::from("global")).as_str() {
            "global" => NetworkKind::Global,
            "mcp_testnet" | "mcp-testnet" => NetworkKind::McpTestnet,
            "lan" => NetworkKind::Lan,
            other => panic!("EVAL_NETWORK={other}: global, mcp_testnet or lan"),
        };
        let weights = match var("EVAL_WEIGHTS", String::from("eu_na_heavy")).as_str() {
            "eu_na_heavy" => Weights::EuNaHeavy,
            "illustrative" => Weights::Illustrative,
            other => panic!("EVAL_WEIGHTS={other}: eu_na_heavy or illustrative"),
        };
        let split = match var("EVAL_SPLIT", String::from("geo")).as_str() {
            "geo" => Split::Geo,
            "index" => Split::Index,
            other => panic!("EVAL_SPLIT={other}: geo or index"),
        };
        Self {
            n: var("EVAL_N", 8),
            seeds: list("EVAL_SEEDS", &[1]),
            slots: var("EVAL_SLOTS", 300),
            post_slots: var("EVAL_POST_SLOTS", 300),
            sig,
            network,
            weights,
            jitter_ms: var("EVAL_JITTER_MS", 3.0),
            uplink_mbps: var("EVAL_UPLINK_MBPS", 1_000),
            skew_ms: var("EVAL_SKEW_MS", 4.0),
            split,
            delta_ms: var("EVAL_DELTA_MS", network.default_delta_ms()),
            tau_ms: var("EVAL_TAU_MS", 100),
            lan_ms: var("EVAL_LAN_MS", 10),
            on_time_ms,
            stall_k: list("EVAL_STALL_K", &[50, 300]),
            heavy_stall_k: list("EVAL_HEAVY_STALL_K", &[2000]),
            scale_n: list("EVAL_SCALE_N", &[4, 8, 16]),
            heavy_scale_n: list("EVAL_HEAVY_SCALE_N", &[32]),
            out: std::env::var_os("EVAL_OUT").map(PathBuf::from),
            label: var("EVAL_LABEL", String::from("unlabeled")),
            losses: percentages("EVAL_LOSS", &[1.0, 10.0]),
            heal_offset_ms: var("EVAL_HEAL_OFFSET_MS", 0),
            warmup_slots: std::env::var("EVAL_WARMUP_SLOTS")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("EVAL_WARMUP_SLOTS")),
            catchup_trace: var("EVAL_CATCHUP_TRACE", 0u8) > 0,
            catchup_step_ms: std::env::var("EVAL_CATCHUP_STEP_MS")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("EVAL_CATCHUP_STEP_MS")),
            seal_lead_ms: std::env::var("EVAL_L_MS")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("EVAL_L_MS")),
            threads: std::env::var("MCP_SIM_THREADS")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("MCP_SIM_THREADS")),
            repeater_ms: std::env::var("EVAL_REPEATER_MS")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("EVAL_REPEATER_MS")),
            cert_retention: std::env::var("EVAL_CERT_RETENTION")
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| v.trim().parse().expect("EVAL_CERT_RETENTION")),
            payload_bytes: optional("EVAL_PAYLOAD_BYTES"),
            operators: optional::<String>("EVAL_OPERATORS")
                .map_or(Operators::Single, |value| Operators::parse(&value)),
            operator_uplink_mbps: var("EVAL_OPERATOR_UPLINK_MBPS", 10_000),
            operator_base_keys: var("EVAL_OPERATOR_BASE_KEYS", 2),
            cutoff: optional::<String>("EVAL_CUTOFF")
                .map_or(Cutoff::Remote, |value| Cutoff::parse(&value)),
            sample_ms: optional("EVAL_SAMPLE_MS"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zipf_operators_cover_every_key() {
        let sizes = Operators::Zipf(15).sizes(190);
        assert_eq!(sizes[..6], [28, 14, 9, 7, 6, 5]);
        assert_eq!(sizes.iter().sum::<u64>(), 190);
        assert_eq!(sizes.iter().filter(|&&keys| keys == 1).count(), 90);
        assert_eq!(Operators::Single.sizes(8), [1; 8]);
        assert_eq!(Operators::Sizes(vec![2, 3]).sizes(8), [3, 2, 1, 1, 1]);
    }
}
