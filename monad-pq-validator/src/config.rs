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
//! (no peer-trusted CapAdvance, F-conductor-cap) and
//! `repeater.certificate_retention` (no certificates, F-repeat) are unused.

use std::{
    fs,
    path::{Path, PathBuf},
};

use monad_mcp_node::config::NodeConfig;
use monad_pq_api::{EpochHandle, NodeId, TimestampDelta, transport::PeerTable};
use monad_pq_cadence::{
    CadenceConfig,
    conductor::{ConductorConfig, InvalidConductorConfig},
};
use monad_pq_ledger::LedgerConfig;
use monad_pq_net::network::RepeaterConfig;
use monad_pq_proposing::ForwardConfig;
use monad_pq_sync::{chain_sync::ChainSyncConfig, state_sync::StateSyncConfig};
use serde::Deserialize;

pub type ConfigError = Box<dyn std::error::Error + Send + Sync>;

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
        }

        let node: NodeConfig = toml::from_str(text)?;
        let Top { pq } = toml::from_str(text)?;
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
        let chain_sync = self.chain_sync();
        if chain_sync.retention == 0 || chain_sync.metablock_batch == 0 {
            return Err("[pq.chain_sync] retention and metablock_batch must be positive".into());
        }
        let view_timeout = self.node.cadence.delta.checked_mul(5).expect("in range");
        if self.repeater().interval > view_timeout {
            tracing::warn!(
                interval_ms = self.repeater().interval.as_millis(),
                "[pq].repeater_interval_ms exceeds Coda's 5 delta view timeout"
            );
        }
        Ok(())
    }

    pub fn new(node: NodeConfig) -> Self {
        Self {
            node,
            pq: PqSection::default(),
        }
    }

    pub fn cadence(&self) -> Result<CadenceConfig, InvalidConductorConfig> {
        Ok(CadenceConfig {
            credential: self.node.credential(),
            delta: self.node.cadence.delta,
            conductor: self.conductor()?,
        })
    }

    pub fn conductor(&self) -> Result<ConductorConfig, InvalidConductorConfig> {
        let cadence = &self.node.cadence;
        ConductorConfig::new(
            cadence.slots_per_window,
            cadence.sync_boundary_slots,
            cadence.slot_interval,
            self.node.genesis_deadline,
        )
    }

    // deviation(F-coda-repeat-interval): the repeater is always on, and its
    // interval must stay well below Coda's 5 delta view timeout; the mcp
    // [repeater] default (5 s) is far above it, so it is not the fallback
    pub fn repeater(&self) -> RepeaterConfig {
        let interval = match self.pq.repeater_interval_ms {
            Some(ms) => TimestampDelta::from_millis(ms),
            None => self.node.cadence.delta.checked_mul(2).expect("in range"),
        };
        RepeaterConfig { interval }
    }

    // deviation(F-udp-laneless): a mempool validator forwards a tx it holds
    // no lane for soon (2 slots after the first unsealed one) to the
    // upcoming holder with the longest tenure over 16 slots
    pub fn forward(&self, me: NodeId, epoch: EpochHandle) -> ForwardConfig {
        ForwardConfig {
            me,
            epoch,
            lead: self.node.proposal.propose_before_deadline,
            margin_slots: 2,
            horizon: 16,
            recent: 4_096,
        }
    }

    // a forwarded tx's time to reach the holder: 2 delta
    pub fn link_margin(&self) -> TimestampDelta {
        self.node.cadence.delta.checked_mul(2).expect("in range")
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
        set(&mut config.lag_threshold, section.lag_threshold);
        set_ms(&mut config.request_retry, section.request_retry_ms);
        set_ms(&mut config.vote_refresh, section.vote_refresh_ms);
        config
    }

    pub fn ledger(&self) -> LedgerConfig {
        LedgerConfig::default()
    }

    // from the validator list, not NodeConfig::peers (a HashMap)
    pub fn peers(&self) -> PeerTable {
        self.node
            .validators
            .iter()
            .map(|validator| (validator.node_id, validator.address))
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
    // where each component's persist log lives, relative to the config
    // file; the binary requires it unless `ephemeral`
    pub persist_dir: Option<PathBuf>,
    // in memory only: a restart starts from genesis and may equivocate
    pub ephemeral: bool,
    pub chain_sync: ChainSyncSection,
    pub state_sync: StateSyncSection,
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
    pub lag_threshold: Option<u64>,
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
"#;

    // the rpc reads this file with the mcp parser alone
    #[test]
    fn one_toml_parses_as_the_mcp_config_and_the_pq_table() {
        let mcp: NodeConfig = toml::from_str(CONFIG).expect("mcp parses with [pq]");
        assert_eq!(mcp.validators.len(), 2);
        let config = Config::from_toml(CONFIG).expect("parses");
        assert_eq!(config.node.node_id, mcp.node_id);
        assert_eq!(config.repeater().interval, TimestampDelta::from_millis(120));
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
        assert_eq!(config.peers().len(), 2);
        config.cadence().expect("a valid conductor");
    }

    #[test]
    fn the_pq_table_is_optional_and_strict() {
        let without = CONFIG.split("[pq]").next().expect("a prefix");
        let config = Config::from_toml(without).expect("parses without [pq]");
        let delta = config.node.cadence.delta;
        assert_eq!(config.repeater().interval, delta.checked_mul(2).unwrap());
        assert!(config.pq.persist_dir.is_none());

        let typo = format!("{without}\n[pq]\nrepeater_interval = 5\n");
        assert!(Config::from_toml(&typo).is_err());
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
}
