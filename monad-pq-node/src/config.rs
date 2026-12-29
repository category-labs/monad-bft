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

//! The validator's configuration: the mcp `NodeConfig` toml, unchanged, so
//! that monad-mcp-rpc (`--node-config`) and monad-mcp-explorer read the same
//! file and the same proposer schedule, plus an optional `[pq]` table that
//! the mcp parser ignores.
//!
//! deviation(F-config-unused): of the mcp tables, `cadence.lag_threshold`
//! (no peer-trusted CapAdvance, F-conductor-cap),
//! `cadence.slots_per_window` and `cadence.sync_boundary_slots` (no windows:
//! the slots run on a fixed schedule, opened by a gate of width
//! `[pq].concurrency`) and `repeater.certificate_retention` (no
//! certificates, F-repeat) are unused.

use std::{
    fs,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
};

use monad_mcp_node::config::NodeConfig;
use monad_pq_api::{
    TimestampDelta,
    da::Scheme,
    transport::{NameRecord, PeerTable},
};
use monad_pq_cadence::{CadenceConfig, Schedule};
use monad_pq_ledger::LedgerConfig;
use monad_pq_net::{
    network::RepeaterConfig,
    transport::{NetworkConfig, dataplane::DataplaneVariant},
};
use monad_pq_sync::{chain_sync::ChainSyncConfig, state_sync::StateSyncConfig};
use serde::Deserialize;

pub type ConfigError = Box<dyn std::error::Error + Send + Sync>;

// [proposal].encoding_scheme when the toml has none; "d33_secp" selects secp
pub const DEFAULT_SCHEME: Scheme = Scheme::D33LeanSig;

pub struct Config {
    pub node: NodeConfig,
    pub pq: PqSection,
}

impl Config {
    // one toml for both parsers: NodeConfig ignores the [pq] table
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        #[derive(Deserialize)]
        struct Top {
            #[serde(default)]
            pq: PqSection,
            #[serde(default)]
            proposal: ProposalProbe,
        }

        #[derive(Default, Deserialize)]
        struct ProposalProbe {
            encoding_scheme: Option<String>,
        }

        let mut node: NodeConfig = toml::from_str(text)?;
        let Top { pq, proposal } = toml::from_str(text)?;
        // the mcp default is d33_secp; a PQ node proposes under leanSig unless set
        if proposal.encoding_scheme.is_none() {
            node.proposal.encoding_scheme = DEFAULT_SCHEME;
        }
        Ok(Self { node, pq })
    }

    // the binary's config: a relative persist_dir is relative to the file
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let mut config = Self::from_toml(&fs::read_to_string(path)?)?;
        if let Some(dir) = &config.pq.persist_dir
            && dir.is_relative()
        {
            let base = path.parent().unwrap_or(Path::new("."));
            config.pq.persist_dir = Some(base.join(dir));
        }
        config.validate()?;
        Ok(config)
    }

    // what the binary requires beyond the parse; the sim's in-memory
    // configs skip it
    pub fn validate(&self) -> Result<(), ConfigError> {
        match (&self.pq.persist_dir, self.pq.ephemeral) {
            (None, false) => {
                return Err("set [pq].persist_dir, or [pq].ephemeral = true to run \
                            without persistence"
                    .into());
            }
            (Some(_), true) => return Err("[pq].ephemeral excludes [pq].persist_dir".into()),
            (None, true) => tracing::warn!(
                "[pq].ephemeral: nothing is persisted, a restarted validator may equivocate"
            ),
            (Some(_), false) => {}
        }
        if self.pq.repeater_interval_ms == Some(0) {
            return Err("[pq].repeater_interval_ms must be positive".into());
        }
        // the schedule and the gate: a node that cannot keep them refuses to
        // start
        self.cadence()?;
        let repeater = self.repeater();
        if repeater.backoff_limit < repeater.interval {
            return Err(
                "[pq].repeater_backoff_limit_ms must be at least the repeater interval".into(),
            );
        }
        let chain_sync = self.chain_sync();
        if chain_sync.retention == 0 || chain_sync.metablock_batch == 0 {
            return Err("[pq.chain_sync] retention and metablock_batch must be positive".into());
        }
        let state_sync = self.state_sync();
        if state_sync.statesync_to_live == 0
            || state_sync.statesync_to_live >= state_sync.live_to_statesync
        {
            return Err(
                "[pq.state_sync] statesync_to_live must be positive and below \
                        live_to_statesync"
                    .into(),
            );
        }
        // after a hand-off Chain Sync pulls up to statesync_to_live slots,
        // plus the head's move meanwhile
        let reach = chain_sync.retention.min(chain_sync.max_catch_up);
        let needed = state_sync
            .statesync_to_live
            .saturating_add(chain_sync.vote_window);
        if reach < needed {
            return Err(format!(
                "[pq.chain_sync] retention and max_catch_up must be at least \
                 [pq.state_sync] statesync_to_live + vote_window ({needed})"
            )
            .into());
        }
        if chain_sync.retention <= state_sync.live_to_statesync {
            return Err("[pq.chain_sync] retention must exceed [pq.state_sync] \
                        live_to_statesync, or a node just under it may need pruned slots"
                .into());
        }
        if reach < state_sync.live_to_statesync {
            tracing::warn!(
                reach,
                live_to_statesync = state_sync.live_to_statesync,
                "a lag between Chain Sync's reach and live_to_statesync waits until it grows \
                 into a state sync"
            );
        }
        // TIMEOUT of monad-pq-coda
        let view_timeout = self.node.cadence.delta.checked_mul(4).expect("in range");
        if repeater.interval > view_timeout {
            tracing::warn!(
                interval_ms = repeater.interval.as_millis(),
                "[pq].repeater_interval_ms exceeds Coda's 4 delta view timeout"
            );
        }
        // deviation(F-repeat-backoff): what a slot dropped while it was
        // declined, or lost, comes again within the limit. The default is
        // the view timeout itself.
        if repeater.backoff_limit > view_timeout {
            tracing::warn!(
                limit_ms = repeater.backoff_limit.as_millis(),
                "[pq].repeater_backoff_limit_ms exceeds Coda's 4 delta view timeout"
            );
        }
        Ok(())
    }

    // keeps `node`'s scheme as given; only `from_toml` defaults it to leanSig
    pub fn new(node: NodeConfig) -> Self {
        Self {
            node,
            pq: PqSection::default(),
        }
    }

    // The bound on the difference of two correct clocks. Absent: twice
    // delta, which is every correct clock within delta of the true time.
    pub fn clock_skew(&self) -> TimestampDelta {
        match self.pq.clock_skew_ms {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => self.node.cadence.delta.checked_mul(2).expect("in range"),
        }
    }

    // The fixed slot schedule: slot s has the deadline genesis_deadline +
    // s · slot_interval and opens `lead` before it. The default lead lets a
    // proposal sealed `propose_before_deadline` ahead, by a proposer whose
    // clock is a skew ahead, find the slot open.
    pub fn schedule(&self) -> Result<Schedule, ConfigError> {
        let cadence = &self.node.cadence;
        if cadence.slot_interval == TimestampDelta::ZERO {
            return Err("cadence.slot_interval must be positive".into());
        }
        let seal_lead = self.node.proposal.propose_before_deadline;
        let lead = match self.pq.lead_ms {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => CadenceConfig::default_lead(cadence.delta, seal_lead, self.clock_skew()),
        };
        Ok(Schedule::new(
            self.node.genesis_deadline,
            cadence.slot_interval,
            lead,
        ))
    }

    pub fn cadence(&self) -> Result<CadenceConfig, ConfigError> {
        let delta = self.node.cadence.delta;
        let schedule = self.schedule()?;
        let clock_skew = self.clock_skew();
        let seal_lead = self.node.proposal.propose_before_deadline;
        if schedule.lead < seal_lead {
            return Err(
                "[pq].lead_ms is below proposal.propose_before_deadline: a proposal would be \
                 sealed for a slot that is not open"
                    .into(),
            );
        }
        if schedule.lead < seal_lead + clock_skew {
            tracing::warn!(
                lead_ms = schedule.lead.as_millis(),
                "[pq].lead_ms is below propose_before_deadline + clock skew: a proposal of a \
                 proposer with a fast clock may find the slot closed"
            );
        }
        let stakes: Vec<u64> = self.node.validators.iter().map(|v| v.stake).collect();
        let bound = CadenceConfig::default_concurrency(&schedule, delta, &stakes);
        let concurrency = match self.pq.concurrency {
            Some(concurrency) => {
                let concurrency =
                    NonZeroU64::new(concurrency).ok_or("[pq].concurrency must be positive")?;
                // accepted above the hard minimum that validate() checks
                if concurrency < bound {
                    tracing::warn!(
                        concurrency,
                        bound,
                        "[pq].concurrency is below the proven bound: after GST a slot may be \
                         declined while Coda still runs, and the bound on the recovery is not \
                         covered"
                    );
                }
                concurrency
            }
            None => bound,
        };
        let book_window = match self.pq.book_window {
            Some(window) => window,
            None => CadenceConfig::default_book_window(concurrency),
        };
        let config = CadenceConfig {
            credential: self.node.credential(),
            delta,
            schedule,
            concurrency,
            clock_skew,
            book_window,
        };
        config
            .validate()
            .map_err(|error| format!("[pq] concurrency {concurrency}: {error}"))?;
        Ok(config)
    }

    // deviation(F-coda-repeat-interval): the repeater is always on, and its
    // interval must stay well below Coda's 4 delta view timeout; the mcp
    // [repeater] default (5 s) is far above it, so it is not the fallback
    pub fn repeater(&self) -> RepeaterConfig {
        let interval = match self.pq.repeater_interval_ms {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => self.node.cadence.delta.checked_mul(2).expect("in range"),
        };
        // deviation(F-repeat-backoff): the longest gap of a slot without
        // progress; twice the interval, 4 delta by default, is the view
        // timeout. The gap grows only after four repeats without a new
        // message of the slot, which a view of a running Coda does not
        // reach, so the limit bounds the redelivery into a stalled slot.
        let backoff_limit = match self.pq.repeater_backoff_limit_ms {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => RepeaterConfig::new(interval).backoff_limit,
        };
        RepeaterConfig {
            interval,
            backoff_limit,
        }
    }

    pub fn chain_sync(&self) -> ChainSyncConfig {
        let section = &self.pq.chain_sync;
        let mut config = ChainSyncConfig::default();
        set(&mut config.lag_threshold, section.lag_threshold);
        set(&mut config.metablock_batch, section.metablock_batch);
        set(&mut config.max_catch_up, section.max_catch_up);
        set_ms(&mut config.pull_retry, section.pull_retry_ms);
        set_ms(&mut config.proposal_timeout, section.proposal_timeout_ms);
        set(&mut config.proposal_window, section.proposal_window);
        set_ms(&mut config.vote_refresh, section.vote_refresh_ms);
        set(&mut config.retention, section.retention);
        config
    }

    pub fn state_sync(&self) -> StateSyncConfig {
        let section = &self.pq.state_sync;
        let mut config = StateSyncConfig::default();
        set(&mut config.live_to_statesync, section.live_to_statesync);
        set(&mut config.statesync_to_live, section.statesync_to_live);
        set_ms(&mut config.request_retry, section.request_retry_ms);
        set_ms(&mut config.vote_refresh, section.vote_refresh_ms);
        config
    }

    pub fn ledger(&self) -> LedgerConfig {
        LedgerConfig::default()
    }

    // The sessions accept at most 8 peers at one IP address by default. A
    // swarm on one host has all its validators there, and the peer table
    // names them, so the limit is at least their count.
    pub fn network(&self) -> NetworkConfig {
        let mut network = NetworkConfig::new(self.node.network.port);
        let section = &self.pq.network;
        set(&mut network.dataplane_variant, section.dataplane);
        set(&mut network.uplink_mbps, section.uplink_mbps);
        let sessions = &mut network.wireauth_config;
        let validators = self.node.validators.len();
        sessions.max_established_peers_per_ip =
            sessions.max_established_peers_per_ip.max(validators);
        network
    }

    // Where the mempool of this node takes transactions. None: it has no
    // input, and a mempool proposer seals empty batches.
    pub fn tx_address(&self) -> Option<SocketAddr> {
        let me = self.node.node_id;
        let mut validators = self.node.validators.iter();
        validators
            .find(|validator| validator.node_id == me)?
            .tx_address
    }

    // from the validator list, not NodeConfig::peers (a HashMap)
    pub fn peers(&self) -> PeerTable {
        self.node
            .validators
            .iter()
            .map(|validator| {
                let address = validator.address;
                (validator.node_id, NameRecord { address })
            })
            .collect()
    }
}

fn set<T>(field: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *field = value;
    }
}

fn set_ms(field: &mut TimestampDelta, value: Option<u64>) {
    set(field, value.map(TimestampDelta::from_millis));
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PqSection {
    // absent: twice the cadence delta
    pub repeater_interval_ms: Option<u64>,
    // the longest gap between the repeats of a slot without progress;
    // absent: twice the repeater interval; equal to it: no back-off
    pub repeater_backoff_limit_ms: Option<u64>,
    // where each component's persist log lives, relative to the config
    // file; the binary requires it unless `ephemeral`
    pub persist_dir: Option<PathBuf>,
    // in memory only: a restart starts from genesis and may equivocate
    pub ephemeral: bool,
    // the bound on the difference of two correct clocks; absent: 2 delta
    pub clock_skew_ms: Option<u64>,
    // a slot opens this long before its deadline; absent: the larger of
    // delta and propose_before_deadline + clock skew
    pub lead_ms: Option<u64>,
    // B, the gate width: slot s opens once the validator halted in every
    // slot up to s - B. Absent: the bound that never blocks a slot after
    // GST, ceil((lead + lambda) / slot_interval), lambda = (16 + 9 k) delta,
    // k the views until a correct Coda leader, taken from the stakes (f + 1
    // for equal stakes). An explicit value below it is accepted with a
    // warning, down to the least B with B slot_interval >= lead + delta
    pub concurrency: Option<u64>,
    // the decline book decides nothing at or beyond cap + book_window;
    // absent: max(2 B, 1024); at least 2 B
    pub book_window: Option<u64>,
    pub chain_sync: ChainSyncSection,
    pub state_sync: StateSyncSection,
    pub network: NetworkSection,
}

// the transport beyond the port of the mcp [network] table
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NetworkSection {
    // "monad-udp", which needs linux, or "tokio-udp"; absent: "monad-udp" on
    // linux and "tokio-udp" elsewhere
    pub dataplane: Option<DataplaneVariant>,
    // the uplink of the host, for a dataplane that paces; absent: 1000
    pub uplink_mbps: Option<u64>,
}

// absent fields keep the component's defaults
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChainSyncSection {
    pub lag_threshold: Option<u64>,
    pub metablock_batch: Option<u64>,
    pub max_catch_up: Option<u64>,
    pub pull_retry_ms: Option<u64>,
    pub proposal_timeout_ms: Option<u64>,
    pub proposal_window: Option<u64>,
    pub vote_refresh_ms: Option<u64>,
    pub retention: Option<u64>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StateSyncSection {
    // slots of lag (agreed state past local execution) that start a state
    // sync, and within which a synced state is handed to Chain Sync
    pub live_to_statesync: Option<u64>,
    pub statesync_to_live: Option<u64>,
    pub request_retry_ms: Option<u64>,
    pub vote_refresh_ms: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"
node_id = 1
proposal_key_pair = 1
cadence_key_pair = 1
genesis_deadline = 1000

[[validators]]
node_id = 1
stake = 1
chorus_pubkey = 1
address = "127.0.0.1:9001"

[[validators]]
node_id = 2
stake = 1
chorus_pubkey = 2
address = "127.0.0.1:9002"

[network]
port = 9001

[ledger]
dir = "/tmp/ledger"

[pq]
repeater_interval_ms = 120
persist_dir = "/tmp/persist"

[pq.chain_sync]
retention = 32

[pq.state_sync]
vote_refresh_ms = 700
statesync_to_live = 1500
"#;

    // the rpc reads this file with the mcp parser alone
    #[test]
    fn one_toml_parses_as_the_mcp_config_and_the_pq_table() {
        let mcp: NodeConfig = toml::from_str(CONFIG).expect("mcp parses with [pq]");
        assert_eq!(mcp.validators.len(), 2);
        let config = Config::from_toml(CONFIG).expect("parses");
        assert_eq!(config.node.node_id, mcp.node_id);
        assert_eq!(config.repeater().interval, TimestampDelta::from_millis(120));
        // twice the interval unless set
        assert_eq!(
            config.repeater().backoff_limit,
            TimestampDelta::from_millis(240)
        );
        assert_eq!(config.pq.persist_dir, Some(PathBuf::from("/tmp/persist")));
        assert_eq!(config.chain_sync().retention, 32);
        assert_eq!(
            config.chain_sync().metablock_batch,
            ChainSyncConfig::default().metablock_batch
        );
        assert_eq!(
            config.state_sync().vote_refresh,
            TimestampDelta::from_millis(700)
        );
        assert_eq!(config.state_sync().statesync_to_live, 1500);
        assert_eq!(config.state_sync().live_to_statesync, 3000);
        assert_eq!(config.peers().iter().count(), 2);
        config.cadence().expect("a valid schedule");
    }

    #[test]
    fn the_pq_table_is_optional_and_strict() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let config = Config::from_toml(without).expect("parses without [pq]");
        let delta = config.node.cadence.delta;
        assert_eq!(config.repeater().interval, delta.checked_mul(2).unwrap());
        assert_eq!(
            config.repeater().backoff_limit,
            delta.checked_mul(4).unwrap()
        );
        assert!(config.pq.persist_dir.is_none());

        let typo = format!("{without}\n[pq]\nrepeater_interval = 5\n");
        assert!(Config::from_toml(&typo).is_err());
    }

    // The schedule and the gate: the defaults follow delta, the seal lead
    // and the validator count; a width that would decline slots in the
    // fault-free case is refused.
    #[test]
    fn the_schedule_and_the_gate_default_and_validate() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let with = |pq: &str| {
            let text = format!("{without}\n[pq]\n{pq}\n");
            Config::from_toml(&text).expect("parses")
        };
        let config = with("");
        let delta = config.node.cadence.delta;
        let tau = config.node.cadence.slot_interval;
        let seal_lead = config.node.proposal.propose_before_deadline;
        let cadence = config.cadence().expect("the defaults are valid");
        let skew = delta.checked_mul(2).unwrap();
        assert_eq!(cadence.clock_skew, skew);
        assert_eq!(
            cadence.schedule.genesis_deadline,
            config.node.genesis_deadline
        );
        assert_eq!(cadence.schedule.slot_interval, tau);
        assert_eq!(cadence.schedule.lead, delta.max(seal_lead + skew));
        // two validators of equal stake: k = 1, lambda = 25 delta
        let span = cadence.schedule.lead.as_nanos() + 25 * delta.as_nanos();
        assert_eq!(cadence.concurrency.get(), span.div_ceil(tau.as_nanos()));
        assert_eq!(
            cadence.book_window,
            (2 * cadence.concurrency.get()).max(1024)
        );

        let set = with("clock_skew_ms = 7\nlead_ms = 900\nconcurrency = 40\nbook_window = 80");
        let cadence = set.cadence().expect("valid");
        assert_eq!(cadence.clock_skew, TimestampDelta::from_millis(7));
        assert_eq!(cadence.schedule.lead, TimestampDelta::from_millis(900));
        assert_eq!((cadence.concurrency.get(), cadence.book_window), (40, 80));

        assert!(with("concurrency = 0").cadence().is_err());
        // B · tau < lead + delta
        let narrow = (cadence.schedule.lead + delta)
            .as_nanos()
            .div_ceil(tau.as_nanos())
            - 1;
        let pq = format!("lead_ms = 900\nconcurrency = {narrow}");
        assert!(with(&pq).cadence().is_err());
        let pq = format!("lead_ms = 900\nconcurrency = {}", narrow + 1);
        assert!(with(&pq).cadence().is_ok());
        // W < 2 B
        assert!(
            with("concurrency = 40\nbook_window = 79")
                .cadence()
                .is_err()
        );
        // a lead below the seal lead
        if seal_lead > TimestampDelta::ZERO {
            assert!(with("lead_ms = 0").cadence().is_err());
        }
        // the binary refuses such a file
        let mut bad = with("concurrency = 0\nephemeral = true");
        assert!(bad.validate().is_err());
        bad.pq.concurrency = None;
        assert!(bad.validate().is_ok());
    }

    // leanSig unless [proposal].encoding_scheme names a scheme
    #[test]
    fn the_proposal_scheme_defaults_to_leansig() {
        let config = Config::from_toml(CONFIG).expect("parses");
        assert_eq!(config.node.proposal.encoding_scheme, Scheme::D33LeanSig);

        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let with = |scheme: &str| {
            let text = format!("{without}\n[proposal]\nencoding_scheme = \"{scheme}\"\n");
            Config::from_toml(&text).map(|config| config.node.proposal.encoding_scheme)
        };
        assert_eq!(with("d33_secp").expect("parses"), Scheme::D33Secp);
        assert_eq!(with("d33_leansig").expect("parses"), Scheme::D33LeanSig);
        assert!(with("d33").is_err());
    }

    // the binary runs only with persistence, or with it disowned explicitly
    #[test]
    fn the_binary_requires_a_persist_dir_relative_to_its_file() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("node.toml");
        let load = |pq: &str| {
            fs::write(&path, format!("{without}\n[pq]\n{pq}\n")).unwrap();
            Config::load(&path)
        };
        assert!(load("").is_err());
        assert!(load("ephemeral = true\npersist_dir = \"p\"").is_err());
        assert!(load("persist_dir = \"p\"\nrepeater_interval_ms = 0").is_err());
        let ephemeral = load("ephemeral = true").expect("loads");
        assert!(ephemeral.pq.persist_dir.is_none());
        let relative = load("persist_dir = \"p\"").expect("loads");
        assert_eq!(relative.pq.persist_dir, Some(dir.path().join("p")));
        let absolute = load("persist_dir = \"/abs/p\"").expect("loads");
        assert_eq!(absolute.pq.persist_dir, Some(PathBuf::from("/abs/p")));
    }

    // the defaults: sync past 3000 slots, hand off within 2000, Chain Sync
    // reaches 3000; a hand-off Chain Sync cannot pull is refused
    #[test]
    fn the_sync_thresholds_are_checked() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |pq: &str| {
            let config = Config::from_toml(&format!("{without}\n[pq]\nephemeral = true\n{pq}\n"))?;
            config.validate().map(|()| config)
        };
        let defaults = load("").expect("valid defaults");
        let (chain_sync, state_sync) = (defaults.chain_sync(), defaults.state_sync());
        assert_eq!(
            (state_sync.live_to_statesync, state_sync.statesync_to_live),
            (3000, 2000)
        );
        assert_eq!(
            (chain_sync.max_catch_up, chain_sync.retention),
            (3000, 4000)
        );
        assert!(load("[pq.state_sync]\nstatesync_to_live = 3000").is_err());
        assert!(load("[pq.state_sync]\nstatesync_to_live = 0").is_err());
        // the reach covers statesync_to_live + vote_window (64)
        assert!(load("[pq.chain_sync]\nmax_catch_up = 2063").is_err());
        load("[pq.chain_sync]\nmax_catch_up = 2064").expect("a reach gap only warns");
        // retention must exceed live_to_statesync
        assert!(load("[pq.chain_sync]\nretention = 3000").is_err());
        load("[pq.chain_sync]\nretention = 3001").expect("valid");
    }

    // the back-off limit: at least the interval, which turns it off
    #[test]
    fn the_repeater_backoff_limit_is_checked() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let load = |pq: &str| {
            let config = Config::from_toml(&format!("{without}\n[pq]\nephemeral = true\n{pq}\n"))?;
            config.validate().map(|()| config)
        };
        let limit = |config: Config| config.repeater().backoff_limit.as_millis();
        let set = load("repeater_interval_ms = 100\nrepeater_backoff_limit_ms = 300");
        assert_eq!(limit(set.expect("valid")), 300);
        let off = load("repeater_interval_ms = 100\nrepeater_backoff_limit_ms = 100");
        assert_eq!(limit(off.expect("valid")), 100);
        assert!(load("repeater_interval_ms = 100\nrepeater_backoff_limit_ms = 99").is_err());
        // below the default interval of twice the delta
        assert!(load("repeater_backoff_limit_ms = 1").is_err());
    }

    #[test]
    fn the_transport_is_the_port_of_the_node_and_the_pq_network_table() {
        let config = Config::from_toml(CONFIG).expect("parses");
        let network = config.network();
        assert_eq!(network.port, 9001);
        let on_linux = cfg!(target_os = "linux");
        let monad_udp = network.dataplane_variant == DataplaneVariant::MonadUdp;
        assert_eq!(monad_udp, on_linux);
        assert_eq!(network.uplink_mbps, 1_000);
        // the default limit of the sessions holds two validators at one address
        assert_eq!(network.wireauth_config.max_established_peers_per_ip, 8);
        assert_eq!(config.tx_address(), None);

        let text = CONFIG.replace(
            "address = \"127.0.0.1:9001\"",
            "address = \"127.0.0.1:9001\"\ntx_address = \"127.0.0.1:9101\"",
        );
        let text = format!("{text}\n[pq.network]\ndataplane = \"tokio-udp\"\nuplink_mbps = 250\n");
        let config = Config::from_toml(&text).expect("parses");
        assert_eq!(config.network().uplink_mbps, 250);
        assert_eq!(config.tx_address(), Some("127.0.0.1:9101".parse().unwrap()));
        let rpc_target = config.node.tx_peers()[&config.node.node_id];
        assert_eq!(Some(rpc_target), config.tx_address());

        let monad = format!("{CONFIG}\n[pq.network]\ndataplane = \"monad-udp\"\n");
        let config = Config::from_toml(&monad).expect("parses");
        let variant = config.network().dataplane_variant;
        assert_eq!(variant, DataplaneVariant::MonadUdp);
        let unknown = format!("{CONFIG}\n[pq.network]\ndataplane = \"quic\"\n");
        assert!(Config::from_toml(&unknown).is_err());
    }
}
