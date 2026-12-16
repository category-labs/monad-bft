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

#![allow(clippy::manual_range_contains)]
#![allow(clippy::identity_op)]
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    hash::Hash,
    num::NonZero,
    sync::Arc,
    time::{Duration, Instant},
};

use bitvec::prelude::*;
use bytes::Bytes;
use indexmap::IndexMap;
use lru::LruCache;
use monad_crypto::certificate_signature::PubKey;
use monad_executor::{ExecutorMetrics, ExecutorMetricsChain};
use monad_raptor::ManagedDecoder;
use monad_types::{NodeId, Stake};
use monad_validator::validator_set::{ValidatorSet, ValidatorSetType as _};
use rand::Rng as _;

use crate::{
    packet::deterministic,
    udp::ValidatedChunk,
    util::{
        compute_hash, AppMessageHash, BroadcastMode, EncodingScheme, GlobalMerkleRoot, NodeIdHash,
    },
};

pub const DECODING_CACHE_METRIC_PREFIX: &str = "monad.raptorcast.decoding_cache";
monad_executor::metric_consts! {
    pub METRIC_RECENTLY_DECODED_HIT {
        name: "monad.raptorcast.decoding_cache.decoded_hit",
        help: "Hits on recently decoded messages",
    }
    pub METRIC_PENDING_HIT {
        name: "monad.raptorcast.decoding_cache.pending_hit",
        help: "Hits on pending messages in cache",
    }
    pub METRIC_NEW_ENTRY {
        name: "monad.raptorcast.decoding_cache.new_entry",
        help: "New entries added to decoding cache",
    }
    pub METRIC_DECODED {
        name: "monad.raptorcast.decoding_cache.decoded",
        help: "Messages successfully decoded",
    }
}

fn init_executor_metrics() -> ExecutorMetrics {
    ExecutorMetrics::with_metric_defs(&[
        METRIC_RECENTLY_DECODED_HIT,
        METRIC_PENDING_HIT,
        METRIC_NEW_ENTRY,
        METRIC_DECODED,
    ])
}

pub(crate) const RECENTLY_DECODED_CACHE_SIZE: usize = 10000;

pub(crate) const BROADCAST_TIER_CONFIG: SoftQuotaCacheConfig = SoftQuotaCacheConfig {
    total_slots: 1000,
    min_slots_per_author: 5,
    max_total_size_per_author: 5 * 4 * 1024 * 1024, // 5*4 MB
    min_slots_per_validator: None,
    max_total_size_per_validator: None,
};

pub(crate) const VALIDATOR_TIER_CONFIG: SoftQuotaCacheConfig = SoftQuotaCacheConfig {
    total_slots: 600,
    min_slots_per_author: 3,
    max_total_size_per_author: 1024 * 1024, // 1 MB
    min_slots_per_validator: None,
    max_total_size_per_validator: None,
};

pub(crate) const P2P_TIER_CONFIG: SoftQuotaCacheConfig = SoftQuotaCacheConfig {
    total_slots: 500,
    min_slots_per_author: 1,
    max_total_size_per_author: 1024 * 1024, // 1 MB
    min_slots_per_validator: None,
    max_total_size_per_validator: None,
};

/// The maximum total message size considered sane for a single cache
/// tier. Panic on startup if a cache's max_total_size exceeds this
/// limit.
pub const MAX_TOTAL_SIZE_LIMIT: usize = 20 * 1024 * 1024 * 1024; // 20 GB

// An abstract size of a message loosely corresponding to the memory
// usage of its corresponding cache entry. We currently use
// app_message_length as the value of this size.
//
// Required properties: (Copy, Add, Sub, Eq, Ord)
type MessageSize = usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum MessageIdentifier {
    AppMessageHash(AppMessageHash),
    GlobalMerkleRoot(GlobalMerkleRoot),
}

#[derive(Debug, Clone)]
pub(crate) struct DecoderCacheConfig {
    // Number of entries to keep in recently decoded cache.
    pub recently_decoded_cache_size: usize,

    pub broadcast_tier: SoftQuotaCacheConfig,
    pub validator_tier: SoftQuotaCacheConfig,
    pub p2p_tier: SoftQuotaCacheConfig,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct SoftQuotaCacheConfig {
    // Number of entries to keep.
    pub total_slots: usize,

    // The reserved cache slots for each author each tier
    pub min_slots_per_author: usize,

    // The cap on the total size of all pending messages per author
    pub max_total_size_per_author: MessageSize,

    // Set the following two fields to None to use the FixedSlot policy.
    // The minimal reserved cache slots for each validator
    pub min_slots_per_validator: Option<usize>,

    // The cap on the total size of all pending messages per validator
    pub max_total_size_per_validator: Option<MessageSize>,
}

impl Default for DecoderCacheConfig {
    fn default() -> Self {
        Self {
            recently_decoded_cache_size: RECENTLY_DECODED_CACHE_SIZE,
            broadcast_tier: BROADCAST_TIER_CONFIG,
            validator_tier: VALIDATOR_TIER_CONFIG,
            p2p_tier: P2P_TIER_CONFIG,
        }
    }
}

pub(crate) struct DecoderCache<PT>
where
    PT: PubKey,
{
    pending_messages: TieredCache<PT>,
    recently_decoded: LruCache<CacheKey, RecentlyDecodedState>,
    metrics: ExecutorMetrics,
}

impl<PT> Default for DecoderCache<PT>
where
    PT: PubKey,
{
    fn default() -> Self {
        Self::new(Default::default())
    }
}

impl<PT> DecoderCache<PT>
where
    PT: PubKey,
{
    pub fn new(config: DecoderCacheConfig) -> Self {
        let recently_decoded_cache_size = NonZero::new(config.recently_decoded_cache_size)
            .expect("recently_decoded_cache_size must be non-zero");

        Self {
            recently_decoded: LruCache::new(recently_decoded_cache_size),
            pending_messages: TieredCache::new(config),
            metrics: init_executor_metrics(),
        }
    }

    pub fn try_decode(
        &mut self,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<'_, PT>,
    ) -> Result<TryDecodeStatus<PT>, TryDecodeError> {
        let cache_key = CacheKey::from_message(message);
        // the usage pattern of this variable is to appease the Rust
        // borrow checker that rejects simple in-place mutation of
        // self.metrics.
        let cache_hit_metric;
        let decoder_state = match self.decoder_state_entry(&cache_key, message, context) {
            Some(MessageCacheEntry::RecentlyDecoded(recently_decoded)) => {
                // the app message was recently decoded
                recently_decoded.handle_message(message)?;
                self.metrics.gauge(METRIC_RECENTLY_DECODED_HIT).inc();
                return Ok(TryDecodeStatus::RecentlyDecoded);
            }

            Some(MessageCacheEntry::Pending(decoder_state)) => {
                // the decoder is in pending state
                decoder_state
                    .handle_message(message)
                    .map_err(TryDecodeError::InvalidSymbol)?;
                cache_hit_metric = METRIC_PENDING_HIT;
                decoder_state
            }

            None => {
                // the decoder state is not in cache, try create a new one
                let decoder_state = DecoderState::from_initial_message(message, context)
                    .map_err(TryDecodeError::InvalidSymbol)?;

                let Some(decoder_state) =
                    self.insert_decoder_state(&cache_key, message, decoder_state, context)
                else {
                    // the cache rejected the new entry
                    self.metrics.gauge(METRIC_NEW_ENTRY).inc();
                    return Ok(TryDecodeStatus::RejectedByCache);
                };
                cache_hit_metric = METRIC_NEW_ENTRY;
                decoder_state
            }
        };

        if !decoder_state.decoder.try_decode() {
            self.metrics.gauge(cache_hit_metric).inc();
            return Ok(TryDecodeStatus::NeedsMoreSymbols);
        }

        let Some(mut decoded) = decoder_state.decoder.reconstruct_source_data() else {
            self.metrics.gauge(cache_hit_metric).inc();
            return Err(TryDecodeError::UnableToReconstructSourceData);
        };

        self.metrics.gauge(cache_hit_metric).inc();

        // decoding succeeds at this point.
        let app_message_len = message
            .app_message_len
            .try_into()
            .expect("usize smaller than u32");
        decoded.truncate(app_message_len);
        let decoded = Bytes::from(decoded);

        let decoder_state = self
            .remove_decoder_state(&cache_key, message, context)
            .expect("decoder state must exist");

        self.recently_decoded
            .put(cache_key, RecentlyDecodedState::from(decoder_state));
        self.metrics.gauge(METRIC_DECODED).inc();

        Ok(TryDecodeStatus::Decoded {
            author: message.author,
            app_message: decoded,
        })
    }

    pub fn mark_tainted(&mut self, message: &ValidatedChunk<PT>) {
        let cache_key = CacheKey::from_message(message);
        if let Some(recently_decoded) = self.recently_decoded.get_mut(&cache_key) {
            recently_decoded.mark_tainted();
        }
    }

    fn decoder_state_entry(
        &mut self,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<'_, PT>,
    ) -> Option<MessageCacheEntry<'_>> {
        if let Some(recently_decoded) = self.recently_decoded.get_mut(cache_key) {
            return Some(MessageCacheEntry::RecentlyDecoded(recently_decoded));
        }

        let cache = self.pending_messages.get_cache_tier(message, context);

        if let Some(decoder_state) = cache.get_mut(cache_key) {
            return Some(MessageCacheEntry::Pending(decoder_state));
        }

        None
    }

    fn insert_decoder_state(
        &mut self,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        decoder_state: DecoderState,
        context: &DecodingContext<'_, PT>,
    ) -> Option<&mut DecoderState> {
        let cache = self.pending_messages.get_cache_tier(message, context);
        cache.insert(cache_key, message, decoder_state, context);
        cache.get_mut(cache_key)
    }

    fn remove_decoder_state(
        &mut self,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<'_, PT>,
    ) -> Option<DecoderState> {
        let cache = self.pending_messages.get_cache_tier(message, context);
        cache.remove(cache_key).map(|(_author, state)| state)
    }

    #[cfg(test)]
    fn pending_len(&self, tier: MessageTier) -> usize {
        match tier {
            MessageTier::Broadcast => self.pending_messages.broadcast.len(),
            MessageTier::Validator => self.pending_messages.validator.len(),
            MessageTier::P2P => self.pending_messages.p2p.len(),
        }
    }

    #[cfg(test)]
    fn total_size(&self, tier: MessageTier) -> MessageSize {
        match tier {
            MessageTier::Broadcast => self.pending_messages.broadcast.total_size(),
            MessageTier::Validator => self.pending_messages.validator.total_size(),
            MessageTier::P2P => self.pending_messages.p2p.total_size(),
        }
    }

    #[cfg(test)]
    fn max_total_size(&self, tier: MessageTier) -> MessageSize {
        match tier {
            MessageTier::Broadcast => self.pending_messages.broadcast.max_total_size(),
            MessageTier::Validator => self.pending_messages.validator.max_total_size(),
            MessageTier::P2P => self.pending_messages.p2p.max_total_size(),
        }
    }

    #[cfg(test)]
    fn recently_decoded_len(&self) -> usize {
        self.recently_decoded.len()
    }

    // run extensive checks to verify the consistency of the
    // cache's state. only used in tests.
    #[cfg(test)]
    fn consistency_breaches(&self) -> Vec<String> {
        self.pending_messages.consistency_breaches()
    }

    pub fn metrics(&self) -> ExecutorMetricsChain<'_> {
        ExecutorMetricsChain::default()
            .push(&self.metrics)
            .push(self.pending_messages.validator.metrics())
            .push(self.pending_messages.broadcast.metrics())
            .push(self.pending_messages.p2p.metrics())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MessageTier {
    Broadcast,
    Validator,
    P2P,
}

impl MessageTier {
    fn from_message<PT>(message: &ValidatedChunk<PT>, context: &DecodingContext<'_, PT>) -> Self
    where
        PT: PubKey,
    {
        if !matches!(message.broadcast_mode, BroadcastMode::Unspecified) {
            return MessageTier::Broadcast;
        }

        if let Some(validator_set) = context.validator_set {
            if validator_set.is_member(&message.author) {
                return MessageTier::Validator;
            }
        }

        MessageTier::P2P
    }
}

struct TieredCache<PT>
where
    PT: PubKey,
{
    broadcast: SoftQuotaCache<PT>,
    validator: SoftQuotaCache<PT>,
    p2p: SoftQuotaCache<PT>,
}

impl<PT> TieredCache<PT>
where
    PT: PubKey,
{
    fn new(config: DecoderCacheConfig) -> Self {
        let prune_config = PruneConfig {
            // TODO: sync with config.udp_message_max_age_ms
            max_unix_ts_ms_delta: Some(10 * 1000), // 10 seconds
            pruning_min_ratio: 0.1,                // prune at least 10% of cache or enter cooldown
            pruning_cooldown: Duration::from_secs(10), // 10 seconds cooldown
        };

        let broadcast_cache = SoftQuotaCache::new("broadcast", config.broadcast_tier, prune_config);
        let validator_cache = SoftQuotaCache::new("validator", config.validator_tier, prune_config);
        let p2p_cache = SoftQuotaCache::new("p2p", config.p2p_tier, prune_config);

        Self {
            broadcast: broadcast_cache,
            validator: validator_cache,
            p2p: p2p_cache,
        }
    }

    fn get_cache_tier<'a>(
        &'a mut self,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<'_, PT>,
    ) -> &'a mut SoftQuotaCache<PT> {
        match MessageTier::from_message(message, context) {
            MessageTier::Broadcast => &mut self.broadcast,
            MessageTier::Validator => &mut self.validator,
            MessageTier::P2P => &mut self.p2p,
        }
    }

    #[cfg(test)]
    fn consistency_breaches(&self) -> Vec<String> {
        let mut breaches = vec![];
        breaches.extend(self.broadcast.consistency_breaches("broadcast"));
        breaches.extend(self.validator.consistency_breaches("validator"));
        breaches.extend(self.p2p.consistency_breaches("p2p"));
        breaches
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct CacheKey {
    inner: Arc<CacheKeyInner>,
}

impl CacheKey {
    fn from_message<PT: PubKey>(message: &ValidatedChunk<PT>) -> Self {
        let message_id = if let Some(root) = message.global_merkle_root() {
            MessageIdentifier::GlobalMerkleRoot(*root)
        } else {
            MessageIdentifier::AppMessageHash(
                message
                    .app_message_hash()
                    .copied()
                    .expect("V0 chunks must have app_message_hash"),
            )
        };
        let inner = CacheKeyInner {
            author_hash: compute_hash(&message.author),
            message_id,
            unix_ts_ms: message.unix_ts_ms,
        };
        Self {
            inner: Arc::new(inner),
        }
    }
}

type UnixTimestamp = u64;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct CacheKeyInner {
    author_hash: NodeIdHash,
    message_id: MessageIdentifier,
    unix_ts_ms: UnixTimestamp,
}

#[derive(Debug, Clone, Copy)]
struct Quota {
    // The cap on the maximum total message size
    pub max_size: MessageSize,
    // The cap on the maximum number of messages
    pub max_slots: usize,
}

trait QuotaPolicy<PT: PubKey>: Send + Sync {
    fn calc_quota(
        &self,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<PT>,
        total_slots: usize,
    ) -> Quota;
}

#[derive(Clone, Copy)]
pub struct PruneConfig {
    max_unix_ts_ms_delta: Option<u64>,

    // if a full pruning sweep only reclaims less than this
    // fraction of the cache, we throttle further pruning for a
    // cooldown period.
    pruning_min_ratio: f32,
    pruning_cooldown: Duration,
}

// Context about the current epoch number and the active validator
// set.
#[derive(Clone, Copy, Debug)]
pub struct DecodingContext<'a, PT: PubKey> {
    validator_set: Option<&'a ValidatorSet<PT>>,
    unix_ts_now: UnixTimestamp,
}

impl<'a, PT: PubKey> DecodingContext<'a, PT> {
    pub fn new(validator_set: Option<&'a ValidatorSet<PT>>, unix_ts_now: UnixTimestamp) -> Self {
        Self {
            validator_set,
            unix_ts_now,
        }
    }

    pub fn validator_set_size(&self) -> Option<usize> {
        self.validator_set.map(|set| set.get_members().len())
    }
}

struct SoftQuotaCacheMetrics {
    pub total_insertions: &'static monad_executor::MetricDef,
    pub total_evictions_from_overquota_author: &'static monad_executor::MetricDef,
    pub total_evictions_from_overquota_others: &'static monad_executor::MetricDef,
    pub total_evictions_from_expiry: &'static monad_executor::MetricDef,
    pub total_random_evictions: &'static monad_executor::MetricDef,
    metrics: ExecutorMetrics,
}

impl SoftQuotaCacheMetrics {
    pub fn new(prefix: &str, tier: &str) -> Self {
        // Leaking is safe because the cache is expected to be constructed only once.
        let full_def = |name: &str, help: &'static str| -> &'static monad_executor::MetricDef {
            Box::leak(Box::new(monad_executor::MetricDef::new(
                format!("{prefix}.{tier}.{name}").leak(),
                help,
            )))
        };

        let total_insertions = full_def("total_insertions", "Total cache insertions");
        let total_evictions_from_overquota_author = full_def(
            "total_evictions_from_overquota_author",
            "Evictions due to per-author quota being exceeded",
        );
        let total_evictions_from_overquota_others = full_def(
            "total_evictions_from_overquota_others",
            "Evictions due to global quota for non-author entries",
        );
        let total_evictions_from_expiry = full_def(
            "total_evictions_from_expiry",
            "Evictions due to message expiry",
        );
        let total_random_evictions =
            full_def("total_random_evictions", "Random evictions to free space");

        Self {
            total_insertions,
            total_evictions_from_overquota_author,
            total_evictions_from_overquota_others,
            total_evictions_from_expiry,
            total_random_evictions,
            metrics: ExecutorMetrics::with_metric_defs(&[
                total_insertions,
                total_evictions_from_overquota_author,
                total_evictions_from_overquota_others,
                total_evictions_from_expiry,
                total_random_evictions,
            ]),
        }
    }

    pub fn incr(&mut self, key: &'static monad_executor::MetricDef, value: usize) {
        self.metrics.gauge(key).add(value as u64);
    }

    pub fn metrics(&self) -> &ExecutorMetrics {
        &self.metrics
    }
}

struct SoftQuotaCache<PT: PubKey> {
    total_slots: usize,
    max_total_size: MessageSize,

    // Any updates to the cache must be atomic such that `cache_store`
    // and `author_index` remain consistent (*) before and after the
    // update. (*): Consistent in the sense that they always track the
    // same set of cache entries.
    cache_store: CacheStore<PT>,
    author_index: AuthorIndex<PT>,

    quota_policy: Box<dyn QuotaPolicy<PT> + Send + Sync>,
    metrics: SoftQuotaCacheMetrics,
}

impl<PT: PubKey> SoftQuotaCache<PT> {
    pub fn new(tier: &str, config: SoftQuotaCacheConfig, prune_config: PruneConfig) -> Self {
        let quota_policy = quota_policy_from_config(&config);
        let metrics = SoftQuotaCacheMetrics::new(DECODING_CACHE_METRIC_PREFIX, tier);

        let approx_num_authors = (config.total_slots / config.min_slots_per_author).max(1);
        let max_total_size = config.max_total_size_per_author * approx_num_authors;

        tracing::info!(
            ?config,
            approx_num_authors,
            max_total_size,
            "initialized SoftQuotaCache"
        );

        if max_total_size > MAX_TOTAL_SIZE_LIMIT {
            panic!("SoftQuotaCache max_total_size ({max_total_size}) exceeds the sane limit of {MAX_TOTAL_SIZE_LIMIT} bytes");
        }

        Self {
            total_slots: config.total_slots,
            max_total_size,
            cache_store: CacheStore::new(config.total_slots),
            author_index: AuthorIndex::new(prune_config),
            quota_policy,
            metrics,
        }
    }

    pub fn insert(
        &mut self,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        decoder_state: DecoderState,
        context: &DecodingContext<PT>,
    ) {
        let quota = self
            .quota_policy
            .calc_quota(message, context, self.total_slots());

        // insert the new cache entry without checking quota.
        self.insert_unchecked(cache_key, message, decoder_state, quota);
        self.metrics.incr(self.metrics.total_insertions, 1);

        if !self.is_full() {
            // cache not full, nothing to evict.
            return;
        }

        // Eviction stage #1: evict from the current message's
        // author who is over-quota.
        if self.author_index.is_author_overquota(&message.author) {
            // current author is over quota, evict overquota cache entries
            // from this author.
            let evicted_keys = self.author_index.enforce_quota(&message.author, context);

            // evicted_keys should be non-empty. However, it may be
            // possible to be empty if the author's quota increases
            // on-the-fly should a by-stake quota policy be used. In
            // this case, we fall back to other eviction mechanisms
            // for safety.
            if !evicted_keys.is_empty() {
                self.cache_store.remove_many(&evicted_keys);
                self.metrics.incr(
                    self.metrics.total_evictions_from_overquota_author,
                    evicted_keys.len(),
                );
                tracing::debug!(
                    ?message,
                    ?context,
                    "enforced decoding cache quota for author"
                );
            }

            if !self.is_full() {
                return;
            }
        }

        // Eviction stage #2: evict from any authors who are
        // over-quota.
        let evicted_keys = self.author_index.enforce_quota_all(context);
        self.cache_store.remove_many(&evicted_keys);
        if !evicted_keys.is_empty() {
            self.metrics.incr(
                self.metrics.total_evictions_from_overquota_others,
                evicted_keys.len(),
            );
            tracing::debug!(
                ?message,
                ?context,
                "enforced decoding cache quota for all authors"
            );

            // check if the evicted keys sufficiently reduced the cache size.
            if !self.is_full() {
                return;
            }
        }

        // Eviction stage #3: evict any expired entries.
        let expired_keys = self.author_index.prune_expired_all(context);
        self.cache_store.remove_many(&expired_keys);
        if !expired_keys.is_empty() {
            self.metrics
                .incr(self.metrics.total_evictions_from_expiry, expired_keys.len());
            tracing::debug!(
                ?message,
                ?context,
                "evicted expired decoding cache entries for all authors"
            );

            if !self.is_full() {
                // the removed keys sufficiently reduced the size of
                // the cache below the limit.
                return;
            }
        }

        // at this point, all authors are within their quota, and no
        // keys are considered expired. but we need to make space for
        // the new entry. this may happen when there are many authors
        // with min_slots config. now we randomly evict cache entries
        // to compensate for the new entry.

        // Eviction stage #4: evict random keys until the cache is
        // not full. Note: we may need to evict multiple entries to
        // attain the cache's size limit.
        while self.is_full() {
            let Some((key, author, _decoder_state)) = self.cache_store.get_random() else {
                tracing::error!(
                    ?message,
                    ?context,
                    ?quota,
                    "decoding cache is full but has no entries to evict"
                );
                return;
            };

            self.author_index.remove(author, &key);
            self.cache_store.remove(&key);
            self.metrics.incr(self.metrics.total_random_evictions, 1);
            tracing::debug!(
                ?message,
                ?context,
                ?quota,
                "dropped a decoding cache entry randomly"
            );
        }
    }

    pub fn remove(&mut self, key: &CacheKey) -> Option<(NodeId<PT>, DecoderState)> {
        let (author, decoder_state) = self.cache_store.remove(key)?;
        self.author_index.remove(&author, key);
        Some((author, decoder_state))
    }

    pub fn get_mut(&mut self, key: &CacheKey) -> Option<&mut DecoderState> {
        self.cache_store.get_decoder_state_mut(key)
    }

    // insert without checking for quota or current cache size.
    fn insert_unchecked(
        &mut self,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        decoder_state: DecoderState,
        quota: Quota,
    ) {
        let author = message.author;
        self.cache_store
            .insert(cache_key.clone(), (author, decoder_state));
        self.author_index
            .insert_unchecked(author, cache_key, message, quota);

        // we allow overshooting cache size by at most to allow the
        // newly inserted entry to be considered for eviction.
        debug_assert!(self.cache_store.len() <= self.total_slots + 1);
    }

    pub fn is_full(&self) -> bool {
        self.cache_store.len() > self.total_slots
            || self.author_index.total_size > self.max_total_size
    }

    pub fn total_slots(&self) -> usize {
        self.total_slots
    }

    #[cfg(test)]
    pub fn max_total_size(&self) -> usize {
        self.max_total_size
    }

    #[cfg(test)]
    pub fn total_size(&self) -> usize {
        self.author_index.total_size
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.cache_store.len()
    }

    fn metrics(&self) -> &ExecutorMetrics {
        self.metrics.metrics()
    }

    #[cfg(test)]
    fn consistency_breaches(&self, prefix: &str) -> Vec<String> {
        let mut breaches = vec![];

        // check if cache size exceeds the total slots
        if self.cache_store.len() > self.total_slots {
            breaches.push(format!("{prefix}.cache-store-overflow"))
        }

        // check if the size exceeds the max size limit
        if self.author_index.total_size > self.max_total_size {
            breaches.push(format!("{prefix}.author-index-overflow"))
        }

        // check if cache store has the same author set as author index
        let author_set_1 = self
            .cache_store
            .store
            .values()
            .map(|(author, _)| *author)
            .collect::<HashSet<_>>();
        let author_set_2 = self
            .author_index
            .per_author_index
            .keys()
            .cloned()
            .collect::<HashSet<_>>();
        if author_set_1 != author_set_2 {
            breaches.push(format!("{prefix}.author-set-mismatch"));
        }

        let key_set_1 = self
            .cache_store
            .store
            .keys()
            .cloned()
            .collect::<HashSet<_>>();
        let key_set_2 = self
            .author_index
            .per_author_index
            .values()
            .flat_map(|index| index.reverse_index.keys().cloned())
            .collect::<HashSet<_>>();

        if key_set_1 != key_set_2 {
            breaches.push(format!("{prefix}.key-set-mismatch"));
        }

        breaches.extend(self.author_index.consistency_breaches(prefix));

        breaches
    }
}

#[derive(Default)]
struct CacheStore<PT: PubKey> {
    store: IndexMap<CacheKey, (NodeId<PT>, DecoderState)>,
}

impl<PT: PubKey> CacheStore<PT> {
    pub fn new(max_size: usize) -> Self {
        assert!(max_size > 0, "max_size must be greater than 0");

        Self {
            store: IndexMap::with_capacity(max_size + 1),
        }
    }

    pub fn insert(&mut self, key: CacheKey, value: (NodeId<PT>, DecoderState)) {
        self.store.insert(key, value);
    }

    pub fn remove(&mut self, key: &CacheKey) -> Option<(NodeId<PT>, DecoderState)> {
        self.store.swap_remove(key)
    }

    pub fn get_decoder_state_mut(&mut self, key: &CacheKey) -> Option<&mut DecoderState> {
        self.store.get_mut(key).map(|entry| &mut entry.1)
    }

    pub fn get_random(&mut self) -> Option<(CacheKey, &NodeId<PT>, &DecoderState)> {
        if self.store.is_empty() {
            return None;
        }

        let random_index = rand::thread_rng().gen_range(0..self.store.len());
        let (key, (author, decoder_state)) =
            self.store.get_index(random_index).expect("cache not empty");

        Some((key.clone(), author, decoder_state))
    }

    pub fn len(&self) -> usize {
        self.store.len()
    }

    pub fn remove_many(&mut self, keys: &[CacheKey]) {
        for key in keys {
            self.remove(key);
        }
    }
}

struct AuthorIndex<PT: PubKey> {
    prune_config: PruneConfig,

    // The total size of all messages in the cache.
    total_size: MessageSize,

    // The chronological index of cache keys per author.
    per_author_index: HashMap<NodeId<PT>, PerAuthorIndex>,

    // Authors exceeding their quota are registered here for quick
    // eviction check.
    overquota_authors: HashSet<NodeId<PT>>,

    pruning_cooldown_until: Option<Instant>,
}

impl<PT: PubKey> AuthorIndex<PT> {
    pub fn new(prune_config: PruneConfig) -> Self {
        Self {
            total_size: 0,
            prune_config,
            per_author_index: HashMap::new(),
            overquota_authors: HashSet::new(),
            pruning_cooldown_until: None,
        }
    }

    pub fn is_author_overquota(&self, author: &NodeId<PT>) -> bool {
        self.overquota_authors.contains(author)
    }

    pub fn insert_unchecked(
        &mut self,
        author: NodeId<PT>,
        cache_key: &CacheKey,
        message: &ValidatedChunk<PT>,
        quota: Quota,
    ) {
        let index = self
            .per_author_index
            .entry(author)
            .or_insert_with(|| PerAuthorIndex::new(quota));

        let message_size = message.app_message_len as MessageSize;

        index.insert(cache_key.clone(), message.unix_ts_ms, message_size);
        self.total_size += message_size;

        if index.is_overquota() {
            self.overquota_authors.insert(author);
        } else {
            // the author's quota may be updated to a larger value
            // such that it is now under quota.
            self.overquota_authors.remove(&author);
        }
    }

    pub fn enforce_quota_all(&mut self, context: &DecodingContext<PT>) -> Vec<CacheKey> {
        let mut evicted_keys = vec![];
        let authors_to_evict: Vec<NodeId<PT>> = self.overquota_authors.iter().cloned().collect();

        for author in authors_to_evict {
            let evicted = self.enforce_quota(&author, context);
            evicted_keys.extend(evicted);
        }

        evicted_keys
    }

    // remove items from the index until the author is under quota.
    pub fn enforce_quota(
        &mut self,
        author: &NodeId<PT>,
        context: &DecodingContext<PT>,
    ) -> Vec<CacheKey> {
        let author_index = match self.per_author_index.get_mut(author) {
            Some(index) => index,
            None => return vec![],
        };

        if !author_index.is_overquota() {
            self.overquota_authors.remove(author);
            return vec![];
        }

        let unix_ts_threshold: Option<UnixTimestamp> = self
            .prune_config
            .max_unix_ts_ms_delta
            .and_then(|delta| context.unix_ts_now.checked_sub(delta));

        let mut evicted_keys = PrunedKeys::empty();

        // we first try only pruning expired keys
        let expired_keys = author_index.prune_expired(unix_ts_threshold);
        evicted_keys.extend(expired_keys);

        // if still over quota, compact the cache to fit under quota
        if author_index.is_overquota() {
            evicted_keys.extend(author_index.compact());
        }

        // remove from overquota_authors list as it is now under
        // quota.
        debug_assert!(!author_index.is_overquota());
        self.overquota_authors.remove(author);

        if author_index.is_empty() {
            // cleanup the author index if empty
            self.per_author_index.remove(author);
        }

        self.reap_pruned(evicted_keys)
    }

    // Prune expired keys from all authors
    pub fn prune_expired_all(&mut self, context: &DecodingContext<PT>) -> Vec<CacheKey> {
        if let Some(until) = self.pruning_cooldown_until {
            if Instant::now() < until {
                return vec![];
            }
        }

        let unix_ts_threshold: Option<UnixTimestamp> = self
            .prune_config
            .max_unix_ts_ms_delta
            .and_then(|delta| context.unix_ts_now.checked_sub(delta));

        let mut authors_to_drop = vec![];
        let mut total_slots = 0;

        let mut pruned_keys = PrunedKeys::empty();
        for (author, author_index) in &mut self.per_author_index {
            total_slots += author_index.len();
            pruned_keys.extend(author_index.prune_expired(unix_ts_threshold));

            if author_index.is_empty() {
                authors_to_drop.push(*author);
            }
            if !author_index.is_overquota() {
                self.overquota_authors.remove(author);
            }
        }

        for author in authors_to_drop {
            self.per_author_index.remove(&author);
        }

        // if we reclaimed less than the minimum ratio of the cache,
        // we throttle further pruning for a cooldown period.
        let expired_keys = self.reap_pruned(pruned_keys);
        let expected_pruning_count = total_slots as f32 * self.prune_config.pruning_min_ratio;
        if (expired_keys.len() as f32) < expected_pruning_count {
            self.pruning_cooldown_until = Some(Instant::now() + self.prune_config.pruning_cooldown);
        }

        expired_keys
    }

    // Decompose the pruned keys and update the total_size.
    pub fn reap_pruned(&mut self, pruned_keys: PrunedKeys) -> Vec<CacheKey> {
        let (keys, reclaimed_size) = pruned_keys.decompose();
        self.total_size -= reclaimed_size;
        keys
    }

    pub fn remove(&mut self, author: &NodeId<PT>, key: &CacheKey) {
        let Some(author_index) = self.per_author_index.get_mut(author) else {
            return;
        };

        let evicted_key = author_index.remove(key);
        if !author_index.is_overquota() {
            self.overquota_authors.remove(author);
            if author_index.is_empty() {
                self.per_author_index.remove(author);
            }
        }
        self.reap_pruned(evicted_key);
    }

    #[cfg(test)]
    fn consistency_breaches(&self, prefix: &str) -> Vec<String> {
        let mut breaches = vec![];

        for author in &self.overquota_authors {
            if !self.per_author_index.contains_key(author) {
                breaches.push(format!("{prefix}.overquota_authors invalid"));
            }
        }

        let mut total_size = self.total_size;
        for (author, author_index) in &self.per_author_index {
            if author_index.is_empty() {
                breaches.push(format!("{prefix}.empty-per-author-index"));
            }

            if author_index.is_overquota() && !self.overquota_authors.contains(author) {
                breaches.push(format!("{prefix}.overquota-set-false-negative"));
            }

            if !author_index.is_overquota() && self.overquota_authors.contains(author) {
                breaches.push(format!("{prefix}.overquota-set-false-positive"));
            }

            total_size -= author_index.total_size;
            breaches.extend(author_index.consistency_breaches(&format!("{prefix}.author")));
        }

        if total_size != 0 {
            breaches.push(format!("{prefix}.total_size_mismatch"));
        }

        breaches
    }
}

// A monoid representing a set of cache keys that allows efficient
// access to the combined message size of the pruned entries. The keys
// are assumed to be unique. A key in this set is considered removed
// from the PerAuthorIndex.
//
// Non-public methods are restricted to be used within PerAuthorIndex
// to maintain its type-level semantic. This type is must_use to
// ensure the AuthorIndex's total_size is properly updated.
#[derive(Debug)]
#[must_use]
struct PrunedKeys {
    keys: Vec<CacheKey>,
    reclaimed_size: MessageSize,
}

impl PrunedKeys {
    pub fn empty() -> Self {
        Self {
            keys: vec![],
            reclaimed_size: 0,
        }
    }

    pub fn extend(&mut self, other: PrunedKeys) {
        self.keys.extend(other.keys);
        self.reclaimed_size += other.reclaimed_size;
    }

    pub fn decompose(self) -> (Vec<CacheKey>, MessageSize) {
        (self.keys, self.reclaimed_size)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            keys: Vec::with_capacity(capacity),
            reclaimed_size: 0,
        }
    }

    fn singleton(key: CacheKey, size: MessageSize) -> Self {
        Self {
            keys: vec![key],
            reclaimed_size: size,
        }
    }
}

// A per-author state tracking the pending messages. Supports
// efficient pruning of cache keys based on unix timestamp or
// epoch. Can be efficiently trimmed down to a designated quota.
struct PerAuthorIndex {
    quota: Quota,
    total_size: MessageSize,
    time_index: BTreeSet<(UnixTimestamp, CacheKey)>,
    reverse_index: HashMap<CacheKey, (UnixTimestamp, MessageSize)>,
}

impl PerAuthorIndex {
    pub fn new(quota: Quota) -> Self {
        Self {
            quota,
            total_size: 0,
            time_index: BTreeSet::new(),
            reverse_index: HashMap::new(),
        }
    }

    pub fn is_overquota(&self) -> bool {
        self.len() > self.quota.max_slots || self.total_size > self.quota.max_size
    }

    pub fn is_empty(&self) -> bool {
        self.reverse_index.is_empty()
    }

    pub fn len(&self) -> usize {
        self.reverse_index.len()
    }

    pub fn remove(&mut self, key: &CacheKey) -> PrunedKeys {
        let Some((unix_ts_ms, size)) = self.reverse_index.remove(key) else {
            return PrunedKeys::empty();
        };

        self.time_index.remove(&(unix_ts_ms, key.clone()));
        self.total_size -= size;
        PrunedKeys::singleton(key.clone(), size)
    }

    pub fn remove_many(&mut self, keys: &[CacheKey]) -> PrunedKeys {
        let mut pruned_keys = PrunedKeys::with_capacity(keys.len());
        for key in keys {
            pruned_keys.extend(self.remove(key));
        }
        pruned_keys
    }

    pub fn filter_oldest(&mut self, count: usize) -> Vec<CacheKey> {
        self.time_index
            .iter()
            .take(count)
            .map(|(_, key)| key.clone())
            .collect()
    }

    pub fn insert(&mut self, cache_key: CacheKey, unix_ts_ms: UnixTimestamp, size: MessageSize) {
        self.time_index.insert((unix_ts_ms, cache_key.clone()));
        self.reverse_index.insert(cache_key, (unix_ts_ms, size));
        self.total_size += size;
    }

    // Remove expired entries.
    pub fn prune_expired(&mut self, unix_ts_threshold: Option<UnixTimestamp>) -> PrunedKeys {
        let mut evicted_keys = PrunedKeys::empty();
        // first, we prune all expired keys
        if let Some(threshold) = unix_ts_threshold {
            evicted_keys.extend(self.prune_by_time(threshold));
        }
        evicted_keys
    }

    // Remove entries until under quota
    pub fn compact(&mut self) -> PrunedKeys {
        let mut evicted_keys = PrunedKeys::empty();

        if !self.is_overquota() {
            return evicted_keys;
        }

        // remove oldest entries until the number of used slots is
        // under quota.
        evicted_keys.extend(self.prune_by_slots(self.quota.max_slots));
        // remove oldest entries until the total size fits.
        evicted_keys.extend(self.prune_by_size(self.quota.max_size));

        debug_assert!(!self.is_overquota());

        evicted_keys
    }

    fn prune_by_time(&mut self, threshold: UnixTimestamp) -> PrunedKeys {
        let mut to_prune_keys = vec![];
        for (unix_ts, key) in &self.time_index {
            if *unix_ts >= threshold {
                break;
            }
            to_prune_keys.push(key.clone());
        }
        self.remove_many(&to_prune_keys)
    }

    fn prune_by_slots(&mut self, target_len: usize) -> PrunedKeys {
        let slots_to_free_up = self.len().saturating_sub(target_len);
        if slots_to_free_up == 0 {
            // do nothing if target_len <= self.len()
            return PrunedKeys::empty();
        }

        let pruned_keys = self.filter_oldest(slots_to_free_up);
        self.remove_many(&pruned_keys)
    }

    fn prune_by_size(&mut self, target_size: MessageSize) -> PrunedKeys {
        let mut pruned_keys = PrunedKeys::empty();
        while self.total_size > target_size {
            let (_, key) = self.time_index.first().expect("author index empty");
            let key = key.clone();
            pruned_keys.extend(self.remove(&key));
        }
        pruned_keys
    }

    #[cfg(test)]
    fn consistency_breaches(&self, prefix: &str) -> Vec<String> {
        let mut breaches = vec![];
        if self.time_index.len() != self.reverse_index.len() {
            breaches.push(format!("{prefix}.time-index-size-mismatch"));
        }

        let mut total_size = self.total_size;
        for (key, (unix_ts, _size)) in &self.reverse_index {
            if !self.time_index.contains(&(*unix_ts, key.clone())) {
                breaches.push(format!("{prefix}.time-index-missing-key"));
            }
            total_size -= *_size;
        }

        if total_size != 0 {
            breaches.push(format!("{prefix}.total-size-mismatch"));
        }

        breaches
    }
}

#[derive(Clone, Copy)]
struct FixedQuota(Quota);
impl FixedQuota {
    fn new(max_slots: usize, max_size: MessageSize) -> Self {
        Self(Quota {
            max_slots,
            max_size,
        })
    }
}

impl<PT: PubKey> QuotaPolicy<PT> for FixedQuota {
    fn calc_quota(
        &self,
        _message: &ValidatedChunk<PT>,
        _context: &DecodingContext<PT>,
        total_slots: usize,
    ) -> Quota {
        Quota {
            max_slots: self.0.max_slots.min(total_slots),
            max_size: self.0.max_size,
        }
    }
}

#[derive(Clone, Copy)]
struct QuotaByStake {
    validator_min_slots: usize,
    non_validator_slots: usize,
    validator_max_size: MessageSize,
    non_validator_max_size: MessageSize,
}
impl QuotaByStake {
    pub fn new(
        validator_min_slots: usize,
        non_validator_slots: usize,
        validator_max_size: MessageSize,
        non_validator_max_size: MessageSize,
    ) -> Self {
        Self {
            validator_min_slots,
            non_validator_slots,
            validator_max_size,
            non_validator_max_size,
        }
    }
}

impl<PT: PubKey> QuotaPolicy<PT> for QuotaByStake {
    fn calc_quota(
        &self,
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<PT>,
        total_slots: usize,
    ) -> Quota {
        // validator set not provided, defaults to non-validator slot.
        let Some(validator_set) = &context.validator_set else {
            return Quota {
                max_slots: self.non_validator_slots.min(total_slots),
                max_size: self.non_validator_max_size,
            };
        };

        // author is not validator, defaults to non-validator slot.
        let Some(stake) = validator_set.get_members().get(&message.author) else {
            return Quota {
                max_slots: self.non_validator_slots.min(total_slots),
                max_size: self.non_validator_max_size,
            };
        };

        // quota = proportional to stake
        let total_stake: Stake = validator_set.get_total_stake();
        let stake_fraction = stake.checked_div(total_stake).unwrap_or(0.0);
        let calculated_slots = (stake_fraction * (total_slots as f64)).ceil() as usize;

        let max_slots = calculated_slots
            .max(self.validator_min_slots)
            .min(total_slots);
        Quota {
            max_slots,
            max_size: self.validator_max_size,
        }
    }
}

enum MessageCacheEntry<'a> {
    Pending(&'a mut DecoderState),
    RecentlyDecoded(&'a mut RecentlyDecodedState),
}

#[derive(Debug)]
pub(crate) enum TryDecodeError {
    InvalidSymbol(InvalidSymbol),
    UnableToReconstructSourceData,
    MessageTainted,
}

#[derive(Debug)]
pub(crate) enum TryDecodeStatus<PT: PubKey> {
    RejectedByCache,
    RecentlyDecoded,
    NeedsMoreSymbols,
    Decoded {
        author: NodeId<PT>,
        app_message: Bytes,
    },
}

#[derive(Debug)]
#[expect(clippy::enum_variant_names)]
pub(crate) enum InvalidSymbol {
    /// The symbol length does not match the expected length.
    InvalidSymbolLength {
        expected_len: usize,
        received_len: usize,
    },
    /// The encoding symbol id is out of bounds for the expected
    /// capacity.
    InvalidSymbolId {
        encoded_symbol_capacity: usize,
        encoding_symbol_id: usize,
    },
    /// The app message length is not consistent
    InvalidAppMessageLength {
        expected_len: usize,
        received_len: usize,
    },
    /// We have already seen a valid symbol with this encoding symbol
    /// id.
    DuplicateSymbol { encoding_symbol_id: usize },
    /// Error when creating a `ManagedDecoder` with invalid parameters (e.g., too many source symbols).
    InvalidDecoderParameter(std::io::Error),
    /// The symbol length is not that of the canonical layout for the
    /// message and its group
    NonCanonical {
        symbol_len: usize,
        // None if there is no possible canonical symbol len
        canonical_symbol_len: Option<usize>,
    },
}

fn canonical_symbol_len<PT: PubKey>(
    symbol_len: usize,
    message: &ValidatedChunk<PT>,
    context: &DecodingContext<'_, PT>,
) -> Result<usize, InvalidSymbol> {
    if !matches!(message.encoding_scheme, EncodingScheme::Deterministic25(_)) {
        // non-deterministic (i.e. v0)
        return Ok(symbol_len);
    }

    let app_message_len = message.app_message_len as usize;
    let canonical_symbol_len = match message.broadcast_mode {
        BroadcastMode::Primary => context.validator_set_size().and_then(|group_size| {
            deterministic::canonical_symbol_len(
                message.encoding_scheme,
                app_message_len,
                group_size,
            )
        }),
        BroadcastMode::Secondary => {
            deterministic::canonical_symbol_len_secondary(message.encoding_scheme, app_message_len)
        }
        BroadcastMode::Unspecified => None,
    };

    if canonical_symbol_len != Some(symbol_len) {
        return Err(InvalidSymbol::NonCanonical {
            symbol_len,
            canonical_symbol_len,
        });
    }
    Ok(symbol_len)
}

impl InvalidSymbol {
    pub fn log<PT: PubKey>(&self, symbol: &ValidatedChunk<PT>, self_id: &NodeId<PT>) {
        match self {
            InvalidSymbol::InvalidSymbolLength {
                expected_len,
                received_len,
            } => {
                tracing::warn!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    app_message_hash =? symbol.app_message_hash,
                    encoding_symbol_id = symbol.chunk_id,
                    expected_len,
                    received_len,
                    "received invalid symbol length"
                );
            }

            InvalidSymbol::InvalidSymbolId {
                encoded_symbol_capacity,
                encoding_symbol_id,
            } => {
                tracing::warn!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    app_message_hash =? symbol.app_message_hash,
                    encoded_symbol_capacity,
                    encoding_symbol_id,
                    "received invalid symbol id"
                );
            }

            InvalidSymbol::InvalidAppMessageLength {
                expected_len,
                received_len,
            } => {
                tracing::warn!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    app_message_hash =? symbol.app_message_hash,
                    encoding_symbol_id = symbol.chunk_id,
                    expected_len,
                    received_len,
                    "received inconsistent app message length"
                );
            }

            InvalidSymbol::DuplicateSymbol { encoding_symbol_id } => {
                tracing::trace!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    app_message_hash =? symbol.app_message_hash,
                    encoding_symbol_id,
                    "received duplicate symbol"
                );
            }

            InvalidSymbol::InvalidDecoderParameter(err) => {
                tracing::error!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    app_message_hash =? symbol.app_message_hash,
                    encoding_symbol_id = symbol.chunk_id,
                    ?err,
                    "invalid parameter for ManagedDecoder::new"
                );
            }

            InvalidSymbol::NonCanonical {
                symbol_len,
                canonical_symbol_len,
            } => {
                tracing::warn!(
                    ?self_id,
                    author =? symbol.author,
                    unix_ts_ms = symbol.unix_ts_ms,
                    merkle_root =? symbol.merkle_root,
                    broadcast_mode =? symbol.broadcast_mode,
                    app_message_len = symbol.app_message_len,
                    symbol_len,
                    ?canonical_symbol_len,
                    "received non-canonical symbol length"
                );
            }
        }
    }
}

// Setup cost grows with K, so a sender must deliver K / divisor symbols to trigger it.
const DECODER_SETUP_DIVISOR: usize = 8;

enum LazyDecoder {
    Collecting {
        num_source_symbols: usize,
        encoded_symbol_capacity: usize,
        symbol_len: usize,
        decoding_countdown: usize,
        symbols: Vec<(usize, Box<[u8]>)>,
    },
    Decoding(ManagedDecoder),
}

impl LazyDecoder {
    fn new(num_source_symbols: usize, encoded_symbol_capacity: usize, symbol_len: usize) -> Self {
        LazyDecoder::Collecting {
            num_source_symbols,
            encoded_symbol_capacity,
            symbol_len,
            decoding_countdown: num_source_symbols.div_ceil(DECODER_SETUP_DIVISOR),
            symbols: Vec::new(),
        }
    }

    fn received_encoded_symbol(
        &mut self,
        symbol: &[u8],
        encoding_symbol_id: usize,
    ) -> Result<(), std::io::Error> {
        match self {
            LazyDecoder::Decoding(decoder) => {
                decoder.received_encoded_symbol(symbol, encoding_symbol_id);
                Ok(())
            }
            LazyDecoder::Collecting {
                num_source_symbols,
                encoded_symbol_capacity,
                symbol_len,
                decoding_countdown,
                symbols,
            } => {
                symbols.push((encoding_symbol_id, symbol.into()));
                *decoding_countdown = decoding_countdown.saturating_sub(1);
                if *decoding_countdown > 0 {
                    return Ok(());
                }

                // expects the checks in validate_chunk_meta to ensure
                // valid parameters such that ManagedDecoder::new() is
                // infallible.
                let mut decoder = ManagedDecoder::new(
                    *num_source_symbols,
                    *encoded_symbol_capacity,
                    *symbol_len,
                )?;
                for (encoding_symbol_id, symbol) in symbols.drain(..) {
                    decoder.received_encoded_symbol(&symbol, encoding_symbol_id);
                }
                *self = LazyDecoder::Decoding(decoder);
                Ok(())
            }
        }
    }

    fn try_decode(&mut self) -> bool {
        match self {
            LazyDecoder::Collecting { .. } => false,
            LazyDecoder::Decoding(decoder) => decoder.try_decode(),
        }
    }

    fn reconstruct_source_data(&self) -> Option<Vec<u8>> {
        match self {
            LazyDecoder::Collecting { .. } => None,
            LazyDecoder::Decoding(decoder) => decoder.reconstruct_source_data(),
        }
    }

    fn symbol_len(&self) -> usize {
        match self {
            LazyDecoder::Collecting { symbol_len, .. } => *symbol_len,
            LazyDecoder::Decoding(decoder) => decoder.symbol_len(),
        }
    }

    #[cfg(test)]
    fn is_collecting(&self) -> bool {
        matches!(self, LazyDecoder::Collecting { .. })
    }
}

struct DecoderState {
    decoder: LazyDecoder,
    app_message_len: usize,
    seen_esis: BitVec<usize, Lsb0>,
}

impl DecoderState {
    pub fn from_initial_message<PT>(
        message: &ValidatedChunk<PT>,
        context: &DecodingContext<'_, PT>,
    ) -> Result<Self, InvalidSymbol>
    where
        PT: PubKey,
    {
        let symbol_len = canonical_symbol_len(message.chunk.len(), message, context)?;

        let app_message_len: usize = message
            .app_message_len
            .try_into()
            .expect("usize smaller than u32");
        let num_source_symbols = message.num_source_symbols;
        let encoded_symbol_capacity = message.encoded_symbol_capacity;
        let decoder = LazyDecoder::new(num_source_symbols, encoded_symbol_capacity, symbol_len);

        let mut decoder_state = DecoderState {
            decoder,
            app_message_len,
            seen_esis: bitvec![usize, Lsb0; 0; encoded_symbol_capacity],
        };

        decoder_state.handle_message(message)?;

        Ok(decoder_state)
    }

    pub fn handle_message<PT>(&mut self, message: &ValidatedChunk<PT>) -> Result<(), InvalidSymbol>
    where
        PT: PubKey,
    {
        self.validate_symbol(message)?;

        let symbol_id = message.chunk_id.into();
        self.seen_esis.set(symbol_id, true);
        self.decoder
            .received_encoded_symbol(&message.chunk, symbol_id)
            .map_err(InvalidSymbol::InvalidDecoderParameter)
    }

    pub fn validate_symbol<PT>(&self, message: &ValidatedChunk<PT>) -> Result<(), InvalidSymbol>
    where
        PT: PubKey,
    {
        validate_symbol(
            message,
            self.decoder.symbol_len(),
            self.app_message_len,
            &self.seen_esis,
        )
    }
}

struct RecentlyDecodedState {
    symbol_len: usize,
    app_message_len: usize,
    seen_esis: BitVec<usize, Lsb0>,
    excess_chunk_count: usize,
    // the flag signifies that although decoding is successful, the
    // message does not pass further validation (e.g. app message hash
    // mismatch).
    message_tainted: bool,
}

impl RecentlyDecodedState {
    pub fn handle_message<PT>(&mut self, message: &ValidatedChunk<PT>) -> Result<(), TryDecodeError>
    where
        PT: PubKey,
    {
        if self.message_tainted {
            // we have already marked this message as tainted, so we skip
            // any further processing.
            return Err(TryDecodeError::MessageTainted);
        }

        validate_symbol(
            message,
            self.symbol_len,
            self.app_message_len,
            &self.seen_esis,
        )
        .map_err(TryDecodeError::InvalidSymbol)?;

        let symbol_id = message.chunk_id.into();
        self.seen_esis.set(symbol_id, true);
        self.excess_chunk_count += 1;

        Ok(())
    }

    pub fn mark_tainted(&mut self) {
        self.message_tainted = true;
    }
}

impl From<DecoderState> for RecentlyDecodedState {
    fn from(decoder_state: DecoderState) -> Self {
        RecentlyDecodedState {
            symbol_len: decoder_state.decoder.symbol_len(),
            app_message_len: decoder_state.app_message_len,
            seen_esis: decoder_state.seen_esis,
            excess_chunk_count: 0,
            message_tainted: false,
        }
    }
}

fn validate_symbol<PT: PubKey>(
    chunk: &ValidatedChunk<PT>,
    symbol_len: usize,
    app_message_len: usize,
    seen_esis: &BitVec,
) -> Result<(), InvalidSymbol> {
    let encoding_symbol_id: usize = chunk.chunk_id.into();

    if symbol_len != chunk.chunk.len() {
        return Err(InvalidSymbol::InvalidSymbolLength {
            expected_len: symbol_len,
            received_len: chunk.chunk.len(),
        });
    }

    if encoding_symbol_id >= seen_esis.len() {
        return Err(InvalidSymbol::InvalidSymbolId {
            encoded_symbol_capacity: seen_esis.len(),
            encoding_symbol_id,
        });
    }

    if chunk.app_message_len as usize != app_message_len {
        return Err(InvalidSymbol::InvalidAppMessageLength {
            expected_len: app_message_len,
            received_len: chunk.app_message_len as usize,
        });
    }

    if seen_esis[encoding_symbol_id] {
        return Err(InvalidSymbol::DuplicateSymbol { encoding_symbol_id });
    }

    Ok(())
}

fn quota_policy_from_config<PT: PubKey>(config: &SoftQuotaCacheConfig) -> Box<dyn QuotaPolicy<PT>> {
    match (
        config.min_slots_per_validator,
        config.max_total_size_per_validator,
    ) {
        (Some(min_slots), Some(max_size)) => Box::new(QuotaByStake::new(
            min_slots,
            config.min_slots_per_author,
            max_size,
            config.max_total_size_per_author,
        )),

        (Some(min_slots), _) => Box::new(QuotaByStake::new(
            min_slots,
            config.min_slots_per_author,
            config.max_total_size_per_author,
            config.max_total_size_per_author,
        )),

        (_, Some(max_size)) => Box::new(QuotaByStake::new(
            config.min_slots_per_author,
            config.min_slots_per_author,
            max_size,
            config.max_total_size_per_author,
        )),

        _ => Box::new(FixedQuota::new(
            config.min_slots_per_author,
            config.max_total_size_per_author,
        )),
    }
}

#[cfg(test)]
mod test {
    use std::collections::BTreeMap;

    use bytes::BytesMut;
    use itertools::Itertools;
    use monad_types::{Epoch, Round, Stake};
    use rand::{rngs::StdRng, seq::SliceRandom as _, SeedableRng as _};

    use super::*;
    use crate::{
        udp::GroupId,
        util::{compute_app_message_hash, BroadcastMode, EncodingScheme, HexBytes},
    };
    type PT = monad_crypto::NopPubKey;

    const EPOCH: Epoch = Epoch(1);
    const UNIX_TS_MS: u64 = 1_000_000;

    // default preset for messages
    const DATA_SIZE: usize = 20; // data per chunk
    const APP_MESSAGE_LEN: usize = 1000; // size of an app message
    const REDUNDANCY: usize = 2; // redundancy factor
    const MIN_DECODABLE_SYMBOLS: usize = APP_MESSAGE_LEN.div_ceil(DATA_SIZE);

    fn node_id(seed: u64) -> NodeId<PT> {
        NodeId::new(PT::from_bytes(&[seed as u8; 32]).unwrap())
    }

    fn make_validator_set(node_stakes: &[(u64, u64)]) -> ValidatorSet<PT> {
        let mut set = BTreeMap::new();
        for (id, stake) in node_stakes {
            let node_id = node_id(*id);
            let stake = Stake::from(*stake);
            set.insert(node_id, stake);
        }

        ValidatorSet::new_unchecked(set)
    }

    fn make_cache(
        p2p_tier_cache_size: usize,
        validator_tier_cache_size: usize,
        broadcast_tier_cache_size: usize,
    ) -> DecoderCache<PT> {
        let mut config = DecoderCacheConfig::default();
        config.broadcast_tier.total_slots = broadcast_tier_cache_size;
        config.validator_tier.total_slots = validator_tier_cache_size;
        config.p2p_tier.total_slots = p2p_tier_cache_size;
        DecoderCache::new(config)
    }

    fn deterministic_chunk(
        broadcast_mode: BroadcastMode,
        depth: u8,
        app_message_len: usize,
    ) -> ValidatedChunk<PT> {
        let layout = deterministic::PacketLayout::new(deterministic::DEFAULT_SEGMENT_LEN, depth);
        let num_source_symbols = app_message_len.div_ceil(layout.symbol_len());
        let group_id = match broadcast_mode {
            BroadcastMode::Secondary => GroupId::Secondary(Round(1)),
            _ => GroupId::Primary(EPOCH),
        };
        ValidatedChunk {
            chunk: Bytes::from(vec![0_u8; layout.symbol_len()]),
            message: Bytes::new(),
            signature: Bytes::new(),
            author: node_id(1),
            group_id,
            unix_ts_ms: UNIX_TS_MS,
            app_message_hash: None,
            merkle_root: HexBytes([depth; 20]),
            app_message_len: app_message_len as u32,
            encoding_scheme: EncodingScheme::Deterministic25(Round(1)),
            broadcast_mode,
            recipient_hash: None,
            chunk_id: 0,
            num_source_symbols,
            encoded_symbol_capacity: num_source_symbols * 3,
        }
    }

    // The layout rule is enforced on the symbol that opens a decoder;
    // a non-canonical one never gets a decoder.
    #[test]
    fn test_non_canonical_symbol_len_opens_no_decoder() {
        let app_message_len = 200 * 1024;
        let scheme = EncodingScheme::Deterministic25(Round(1));
        let validator_set = make_validator_set(&[(1, 1), (2, 1), (3, 1)]);
        let primary = DecodingContext::new(Some(&validator_set), UNIX_TS_MS);
        let secondary = DecodingContext::new(None, UNIX_TS_MS);
        let mut cache = make_cache(1, 1, 1);

        let depth =
            deterministic::canonical_tree_depth(scheme, app_message_len, validator_set.len())
                .unwrap();
        let canonical = deterministic_chunk(BroadcastMode::Primary, depth, app_message_len);
        // No validator set, or no mode, gives no canonical layout.
        assert!(matches!(
            cache.try_decode(&canonical, &secondary),
            Err(TryDecodeError::InvalidSymbol(InvalidSymbol::NonCanonical {
                canonical_symbol_len: None,
                ..
            }))
        ));
        let modeless = deterministic_chunk(BroadcastMode::Unspecified, depth, app_message_len);
        assert!(matches!(
            cache.try_decode(&modeless, &primary),
            Err(TryDecodeError::InvalidSymbol(InvalidSymbol::NonCanonical {
                canonical_symbol_len: None,
                ..
            }))
        ));
        assert!(matches!(
            cache.try_decode(&canonical, &primary),
            Ok(TryDecodeStatus::NeedsMoreSymbols)
        ));
        let deeper = deterministic_chunk(BroadcastMode::Primary, depth + 1, app_message_len);
        for _ in 0..2 {
            assert!(matches!(
                cache.try_decode(&deeper, &primary),
                Err(TryDecodeError::InvalidSymbol(InvalidSymbol::NonCanonical {
                    symbol_len,
                    canonical_symbol_len,
                })) if symbol_len == deeper.chunk.len()
                    && canonical_symbol_len == Some(canonical.chunk.len())
            ));
        }

        // Primary and secondary chunks share the broadcast tier, whose
        // single slot the primary entry above holds.
        let mut cache = make_cache(1, 1, 1);
        let depth = deterministic::canonical_tree_depth_secondary(scheme, app_message_len).unwrap();
        let canonical = deterministic_chunk(BroadcastMode::Secondary, depth, app_message_len);
        assert!(matches!(
            cache.try_decode(&canonical, &secondary),
            Ok(TryDecodeStatus::NeedsMoreSymbols)
        ));
        let deeper = deterministic_chunk(BroadcastMode::Secondary, depth + 1, app_message_len);
        assert!(matches!(
            cache.try_decode(&deeper, &secondary),
            Err(TryDecodeError::InvalidSymbol(InvalidSymbol::NonCanonical {
                symbol_len,
                canonical_symbol_len,
            })) if symbol_len == deeper.chunk.len()
                && canonical_symbol_len == Some(canonical.chunk.len())
        ));
    }

    fn encode_shuffled(
        app_message: &[u8],
        encoded_symbol_capacity: usize,
        rng: &mut impl rand::Rng,
    ) -> Vec<(usize, Vec<u8>)> {
        let encoder = monad_raptor::Encoder::new(app_message, DATA_SIZE).unwrap();
        let mut symbols = (0..encoded_symbol_capacity)
            .map(|symbol_id| {
                let mut symbol = vec![0_u8; DATA_SIZE];
                encoder.encode_symbol(&mut symbol, symbol_id);
                (symbol_id, symbol)
            })
            .collect_vec();
        symbols.shuffle(rng);
        symbols
    }

    #[test]
    fn test_decoder_setup_waits_for_countdown() {
        let num_source_symbols = MIN_DECODABLE_SYMBOLS;
        let encoded_symbol_capacity = num_source_symbols * REDUNDANCY;
        let countdown = num_source_symbols.div_ceil(DECODER_SETUP_DIVISOR);
        assert!(countdown > 1);
        let app_message = vec![1_u8; APP_MESSAGE_LEN];
        let mut rng = StdRng::seed_from_u64(0);
        let symbols = encode_shuffled(&app_message, encoded_symbol_capacity, &mut rng);

        let mut decoder = LazyDecoder::new(num_source_symbols, encoded_symbol_capacity, DATA_SIZE);
        for (symbol_id, symbol) in &symbols[..countdown - 1] {
            decoder.received_encoded_symbol(symbol, *symbol_id).unwrap();
            assert!(!decoder.try_decode());
            assert!(decoder.is_collecting());
        }

        let (symbol_id, symbol) = &symbols[countdown - 1];
        decoder.received_encoded_symbol(symbol, *symbol_id).unwrap();
        assert!(!decoder.is_collecting());
    }

    fn assert_lazy_matches_eager(num_source_symbols: usize, rng: &mut StdRng) {
        let app_message_len = num_source_symbols * DATA_SIZE;
        let encoded_symbol_capacity = num_source_symbols * 3;
        let app_message = (0..app_message_len).map(|i| i as u8).collect_vec();
        let symbols = encode_shuffled(&app_message, encoded_symbol_capacity, rng);

        let mut lazy = LazyDecoder::new(num_source_symbols, encoded_symbol_capacity, DATA_SIZE);
        let lazy_decoded_at = symbols.iter().position(|(symbol_id, symbol)| {
            lazy.received_encoded_symbol(symbol, *symbol_id).unwrap();
            lazy.try_decode()
        });

        let mut eager =
            ManagedDecoder::new(num_source_symbols, encoded_symbol_capacity, DATA_SIZE).unwrap();
        let eager_decoded_at = symbols.iter().position(|(symbol_id, symbol)| {
            eager.received_encoded_symbol(symbol, *symbol_id);
            eager.try_decode()
        });

        assert_eq!(
            lazy_decoded_at, eager_decoded_at,
            "K = {num_source_symbols}"
        );
        assert!(lazy_decoded_at.is_some(), "K = {num_source_symbols}");
        let mut decoded = lazy.reconstruct_source_data().unwrap();
        decoded.truncate(app_message_len);
        assert_eq!(decoded, app_message);
    }

    // Deferred setup must decode at the same symbol as an eager decoder fed the same order.
    #[test]
    fn test_lazy_decoder_matches_eager() {
        let mut rng = StdRng::seed_from_u64(0);
        for num_source_symbols in [1, 8, 9, 64, 300] {
            for _ in 0..20 {
                assert_lazy_matches_eager(num_source_symbols, &mut rng);
            }
        }
    }

    fn make_symbols(
        app_message: &Bytes,
        author: NodeId<PT>,
        unix_ts_ms: u64,
    ) -> Vec<ValidatedChunk<PT>> {
        let data_size = DATA_SIZE;
        let num_source_symbols = app_message.len().div_ceil(data_size);
        let num_symbols = num_source_symbols * REDUNDANCY;

        assert!(num_symbols >= app_message.len() / data_size);
        let app_message_hash = compute_app_message_hash(app_message);
        let encoder = monad_raptor::Encoder::new(app_message, data_size).unwrap();

        let mut chunks = Vec::with_capacity(num_symbols);
        for symbol_id in 0..num_symbols {
            let mut chunk = BytesMut::zeroed(data_size);
            encoder.encode_symbol(&mut chunk, symbol_id);
            let chunk = ValidatedChunk {
                chunk_id: symbol_id as u16,
                author,
                app_message_hash: Some(app_message_hash),
                merkle_root: HexBytes([0; 20]),
                app_message_len: app_message.len() as u32,
                encoding_scheme: EncodingScheme::Unspecified,
                broadcast_mode: BroadcastMode::Unspecified,
                chunk: chunk.freeze(),
                // these fields are never touched in this module
                signature: Bytes::new(),
                recipient_hash: None,
                message: Bytes::new(),
                group_id: GroupId::Primary(EPOCH),
                unix_ts_ms,
                num_source_symbols,
                encoded_symbol_capacity: num_symbols,
            };
            chunks.push(chunk);
        }
        chunks
    }

    #[test]
    fn test_successful_decoding() {
        let app_message = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let author = node_id(0);
        let symbols = make_symbols(&app_message, author, UNIX_TS_MS);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        for n in 0..MIN_DECODABLE_SYMBOLS {
            let mut cache = make_cache(10, 10, 10);
            let part_of_messages = symbols.iter().take(n);
            let res = try_decode_all(&mut cache, &context, part_of_messages)
                .expect("Decoding should succeed");
            assert!(res.is_empty(), "Should not decode any message yet");
        }

        for n in MIN_DECODABLE_SYMBOLS..symbols.len() {
            let mut cache = make_cache(10, 10, 10);
            let part_of_messages = symbols.iter().take(n);
            let res = try_decode_all(&mut cache, &context, part_of_messages)
                .expect("Decoding should succeed");
            assert!(res.len() <= 1);

            // >99.9% decoding successful rate
            if n >= MIN_DECODABLE_SYMBOLS * 12 / 10 {
                assert_eq!(res.len(), 1, "Should decode with enough symbols");
            }
        }

        let mut cache = make_cache(10, 10, 10);
        let all_messages = symbols.iter();
        let res =
            try_decode_all(&mut cache, &context, all_messages).expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());

        assert_eq!(res.len(), 1, "Should decode one message");
        assert_eq!(
            res[0].0, author,
            "Decoded message should be from the correct author"
        );
        assert_eq!(
            res[0].1, app_message,
            "Decoded message should match the original app message"
        );
    }

    #[test]
    fn test_tiered_caches_work_independently() {
        let symbols_p2p = make_symbols(
            &Bytes::from(vec![1u8; APP_MESSAGE_LEN]),
            node_id(0),
            UNIX_TS_MS,
        );

        let mut symbols_broadcast = make_symbols(
            &Bytes::from(vec![2u8; APP_MESSAGE_LEN]),
            node_id(1),
            UNIX_TS_MS,
        );
        symbols_broadcast
            .iter_mut()
            .for_each(|msg| msg.broadcast_mode = BroadcastMode::Primary);

        let symbols_validator = make_symbols(
            &Bytes::from(vec![3u8; APP_MESSAGE_LEN]),
            node_id(1),
            UNIX_TS_MS,
        );

        let validator_set = make_validator_set(&[(1, 100)]);

        let mut all_symbols: Vec<_> = []
            .into_iter()
            .chain(symbols_broadcast)
            .chain(symbols_validator)
            .chain(symbols_p2p)
            .collect();
        all_symbols.shuffle(&mut rand::thread_rng());

        // single slot per tier is enough
        let mut cache = make_cache(1, 1, 1);

        let context = DecodingContext::new(Some(&validator_set), UNIX_TS_MS);
        let res = try_decode_all(&mut cache, &context, all_symbols.iter())
            .expect("Decoding should succeed");

        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 3, "Should decode all three messages");
    }

    #[test]
    fn test_recently_decoded_message_handling() {
        let app_message = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let author = node_id(0);
        let symbols = make_symbols(&app_message, author, UNIX_TS_MS);
        let context = DecodingContext::new(None, UNIX_TS_MS);
        let mut cache = make_cache(10, 10, 10);

        // Decode a message completely.
        let res = try_decode_all(&mut cache, &context, symbols.iter().skip(1))
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 1);
        assert_eq!(cache.recently_decoded_len(), 1);

        // Send one more symbol for the same message.
        let res = cache.try_decode(&symbols[0], &context).unwrap();
        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(res, TryDecodeStatus::RecentlyDecoded));
    }

    #[test]
    fn test_time_based_eviction() {
        let mut cache = make_cache(10, 10, 10);
        let old_ts = UNIX_TS_MS - 200000;
        let app_message = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let author = node_id(0);
        let symbols = make_symbols(&app_message, author, old_ts);
        let context = DecodingContext::new(None, old_ts);

        // Insert an old message.
        let _ = cache.try_decode(&symbols[0], &context);
        assert_eq!(cache.pending_len(MessageTier::P2P), 1);

        // Fill the cache to trigger pruning.
        for i in 0..10 {
            let new_app_message = Bytes::from(vec![2u8; APP_MESSAGE_LEN]);
            let new_author = node_id(i);
            let new_symbols = make_symbols(&new_app_message, new_author, UNIX_TS_MS);
            let new_context = DecodingContext::new(None, UNIX_TS_MS);
            let _ = cache.try_decode(&new_symbols[0], &new_context);
            assert!(cache.consistency_breaches().is_empty());
        }

        // The old message should be pruned.
        assert_eq!(cache.pending_len(MessageTier::P2P), 10);
        let key = CacheKey::from_message(&symbols[0]);
        assert!(cache
            .decoder_state_entry(&key, &symbols[0], &context)
            .is_none());
    }

    #[test]
    fn test_stake_based_quota_allocation() {
        // Author 0 has 80% of the stake, so should get 80% of the cache slots.
        // Author 1 has 20% of the stake, so should get 20% of the cache slots.
        let validator_set = make_validator_set(&[(0, 80), (1, 20)]);

        // Part 1 is designed to be contain insufficient symbols
        let mut all_symbols_part_1 = vec![];
        let mut all_symbols_part_2 = vec![];

        // Insert 10 messages for each author
        for i in 0..10 {
            let app_msg = Bytes::from(vec![0 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(0), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![10 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);
        }

        let mut config = DecoderCacheConfig::default();
        config.validator_tier.total_slots = 10; // cache size: 10
        config.validator_tier.min_slots_per_validator = Some(2);

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(Some(&validator_set), UNIX_TS_MS);
        let res = try_decode_all(&mut cache, &context, all_symbols_part_1.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 0);
        assert_eq!(cache.recently_decoded_len(), 0);

        // Cache is full but not exceeding max size
        assert_eq!(cache.pending_len(MessageTier::Validator), 10);

        let res = try_decode_all(&mut cache, &context, all_symbols_part_2.iter())
            .expect("Decoding should succeed");
        // Cache size is capped to 10, so only 10 messages can be decoded
        assert_eq!(res.len(), 10);

        assert!(cache.consistency_breaches().is_empty());
        let author_msg_count = res.into_iter().counts_by(|sym| sym.0);
        assert_eq!(author_msg_count[&node_id(0)], 8);
        assert_eq!(author_msg_count[&node_id(1)], 2);
    }

    #[test]
    fn test_quota_bounds() {
        // Scenario
        // ========
        //
        // Cache size: 10, validator min slot: 2, non-validator min slot: 1
        //
        // Author 0: 50% stake, no message (quota: 5)
        // Author 1: 49% stake, 10 pending messages (quota: 5)
        // Author 2: 1% stake, 10 pending messages (quota: 2)
        // Author 3: non-validator, 10 pending messages (quota: 1)
        //
        // The total messages exceeds the cache size of 10. So cache
        // slots will be evicted. However, since only 8 slots are
        // actually used, each author is guaranteed to occupy use
        // up to their quota.

        let mut config = DecoderCacheConfig::default();
        // cache size: 10, validators have at least 2 slots, non-validators have at least 1 slot
        config.broadcast_tier.total_slots = 10;
        config.broadcast_tier.min_slots_per_validator = Some(2);
        config.broadcast_tier.min_slots_per_author = 1;

        let validator_set = make_validator_set(&[(0, 50), (1, 49), (2, 1)]);
        // Author 3 is not a validator.

        // Part 1 is designed to be contain insufficient symbols
        let mut all_symbols_part_1 = vec![];
        let mut all_symbols_part_2 = vec![];

        // Insert 10 messages for authors 1,2,3
        for i in 0..10 {
            let app_msg = Bytes::from(vec![0 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![10 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(2), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![20 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(3), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);
        }

        // Use broadcast tier so that validator's and non-validator's
        // messages get mixed in the same cache.
        for msg in &mut all_symbols_part_1 {
            msg.broadcast_mode = BroadcastMode::Primary;
        }
        for msg in &mut all_symbols_part_2 {
            msg.broadcast_mode = BroadcastMode::Primary;
        }

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(Some(&validator_set), UNIX_TS_MS);
        let res = try_decode_all(&mut cache, &context, all_symbols_part_1.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 0);
        assert_eq!(cache.recently_decoded_len(), 0);

        // Cache is full but not exceeding max size
        assert_eq!(cache.pending_len(MessageTier::Broadcast), 10);

        let res = try_decode_all(&mut cache, &context, all_symbols_part_2.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());

        let decoded = res.len();
        assert!(decoded <= 10 && decoded >= 8);

        let author_msg_count = res.iter().counts_by(|sym| sym.0);
        assert!(author_msg_count[&node_id(1)] >= 5);
        assert!(author_msg_count[&node_id(2)] >= 2);
        assert!(author_msg_count[&node_id(3)] >= 1);
    }

    #[test]
    fn test_fixed_slot_quota_allocation() {
        // part 1 is designed to be contain insufficient symbols
        let mut all_symbols_part_1 = vec![];
        let mut all_symbols_part_2 = vec![];

        // Insert 10 messages for each author
        for i in 0..10 {
            let app_msg = Bytes::from(vec![0 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(0), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![10 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);
        }

        let mut config = DecoderCacheConfig::default();
        config.p2p_tier.total_slots = 10; // cache size: 10
        config.p2p_tier.min_slots_per_author = 2; // each author gets at least 2 slots

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(None, UNIX_TS_MS);
        let res = try_decode_all(&mut cache, &context, all_symbols_part_1.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 0);
        assert_eq!(cache.recently_decoded_len(), 0);

        // Cache is full but not exceeding max size
        assert_eq!(cache.pending_len(MessageTier::P2P), 10);

        let res = try_decode_all(&mut cache, &context, all_symbols_part_2.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());

        // cache size is capped to 10, so at most 10 messages can be decoded
        let decoded = res.len();
        assert!(decoded <= 10 && decoded >= 4);

        let author_msg_count = res.into_iter().counts_by(|sym| sym.0);
        assert!(author_msg_count[&node_id(0)] >= 2);
        assert!(author_msg_count[&node_id(1)] >= 2);
    }

    #[test]
    fn test_force_randomized_eviction() {
        // Scenario
        // ========
        //
        // Cache size: 10, min slot size: 5
        //
        // Author 0: 10 pending messages (quota: 5)
        // Author 1: 10 pending messages (quota: 5)
        // Author 2: 10 pending messages (quota: 5)
        //
        // The total number of messages (30) exceeds the cache size
        // (10). So cache entries will be evicted. In addition, the
        // sum of all quotas in use (15) exceeds the size of the cache
        // (10). Therefore, the cache will randomly evict entries.

        let mut config = DecoderCacheConfig::default();
        config.p2p_tier.total_slots = 10;
        config.p2p_tier.min_slots_per_author = 5;

        // Part 1 is designed to be contain insufficient symbols
        let mut all_symbols_part_1 = vec![];
        let mut all_symbols_part_2 = vec![];

        // Insert 10 messages for authors 0,1,2
        for i in 0..10 {
            let app_msg = Bytes::from(vec![0 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(0), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![10 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);

            let app_msg = Bytes::from(vec![20 + i; APP_MESSAGE_LEN]);
            let mut symbols = make_symbols(&app_msg, node_id(2), UNIX_TS_MS);
            all_symbols_part_2.extend(symbols.split_off(MIN_DECODABLE_SYMBOLS));
            all_symbols_part_1.extend(symbols);
        }

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(None, UNIX_TS_MS);
        let res = try_decode_all(&mut cache, &context, all_symbols_part_1.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(res.len(), 0);

        // Cache is full but not exceeding max size
        assert_eq!(cache.pending_len(MessageTier::P2P), 10);

        let res = try_decode_all(&mut cache, &context, all_symbols_part_2.iter())
            .expect("Decoding should succeed");
        assert!(cache.consistency_breaches().is_empty());

        // Cache size is capped to 10, so at most 10 messages can be
        // decoded. However, due to the random eviction, it's likely
        // that fewer than 10 messages get decoded.
        let decoded = res.len();
        assert!(decoded <= 10);
    }

    #[test]
    fn test_invalid_symbol_rejection() {
        let mut cache = make_cache(10, 10, 10);
        let app_message = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let author = node_id(0);
        let symbols = make_symbols(&app_message, author, UNIX_TS_MS);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        // Insert a valid symbol first.
        let _ = cache.try_decode(&symbols[0], &context);
        assert!(cache.consistency_breaches().is_empty());

        // Invalid symbol length.
        let mut invalid_symbol = symbols[1].clone();
        invalid_symbol.chunk_id = u16::MAX;
        let res = cache.try_decode(&invalid_symbol, &context);
        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(res, Err(TryDecodeError::InvalidSymbol(_))));

        // Invalid symbol id.
        let mut invalid_symbol = symbols[1].clone();
        invalid_symbol.chunk_id = 9999;
        let res = cache.try_decode(&invalid_symbol, &context);
        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(res, Err(TryDecodeError::InvalidSymbol(_))));

        // Symbol already seen.
        let res = cache.try_decode(&symbols[0], &context);
        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(res, Err(TryDecodeError::InvalidSymbol(_))));
    }

    #[test]
    fn test_cache_rejection_on_slots_full() {
        let author = node_id(0);
        let mut config = DecoderCacheConfig::default();
        config.p2p_tier.total_slots = 2;
        config.p2p_tier.min_slots_per_author = 2;

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        // Fill the cache.
        let app_message0 = Bytes::from(vec![0u8; APP_MESSAGE_LEN]);
        let symbols0 = make_symbols(&app_message0, author, UNIX_TS_MS + 2);
        let _ = cache.try_decode(&symbols0[0], &context);
        assert!(cache.consistency_breaches().is_empty());

        let app_message1 = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let symbols1 = make_symbols(&app_message1, author, UNIX_TS_MS + 1);
        let _ = cache.try_decode(&symbols1[0], &context);
        assert!(cache.consistency_breaches().is_empty());

        assert_eq!(cache.pending_len(MessageTier::P2P), 2);

        // Try to insert an older message.
        let app_message2 = Bytes::from(vec![2u8; APP_MESSAGE_LEN]);
        let symbols2 = make_symbols(&app_message2, author, UNIX_TS_MS);
        let res = cache.try_decode(&symbols2[0], &context);
        assert!(cache.consistency_breaches().is_empty());
        assert_eq!(cache.pending_len(MessageTier::P2P), 2);

        assert!(matches!(res, Ok(TryDecodeStatus::RejectedByCache)));
    }

    #[test]
    fn test_cache_rejection_on_size_limit() {
        let author = node_id(0);
        let mut config = DecoderCacheConfig::default();
        // each author can store 2 full-sized messages before hitting
        // max_size quota
        config.p2p_tier.max_total_size_per_author = APP_MESSAGE_LEN * 2;
        // expected number of authors = 10/5 = 2
        // max total_size is 2*2*APP_MESSAGE_LEN (4 full-sized messages)
        config.p2p_tier.total_slots = 10;
        // each author can have 5 slots.
        config.p2p_tier.min_slots_per_author = 5;

        let mut cache = DecoderCache::new(config);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        // take a single symbol for a given message
        let partial_symbol = |msg: u8, ts: UnixTimestamp| {
            let app_msg = Bytes::from(vec![msg; APP_MESSAGE_LEN]);
            make_symbols(&app_msg, author, ts)[0].clone()
        };

        // feed the cache four messages.
        for i in 1..=4 {
            let res = cache.try_decode(&partial_symbol(i, UNIX_TS_MS), &context);
            assert!(cache.consistency_breaches().is_empty());
            assert!(matches!(res, Ok(TryDecodeStatus::NeedsMoreSymbols)));
            assert!(cache.pending_len(MessageTier::P2P) == i as usize);
            assert!(cache.pending_len(MessageTier::P2P) < 10); // cache slots not full
        }

        // try to insert a 5th message. the cache rejects the message
        // despite the existence of empty slots, because the cache's
        // total_size limit is exceeded.
        let res = cache.try_decode(&partial_symbol(5, UNIX_TS_MS - 1), &context);
        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(res, Ok(TryDecodeStatus::RejectedByCache)));
        // the offending author's max_size quota is enforced
        assert!(cache.pending_len(MessageTier::P2P) == 2);
    }

    #[test]
    fn test_eviction_cascade_on_enforce_quota() {
        // Test the scenario where enforce_quota_all remove entries
        // but cache remains full by size. Thus requiring cascaded
        // evictions.
        //
        // Config:
        // - total_slots=5,
        // - min_slots_per_author=2
        // - max_total_size_per_author=1000
        // - max_total_size=2000
        //
        // State:
        // - Author 0: 3 small msgs (size=300 each), slots=3, size=900 (overquota by slots)
        // - Author 1: 2 small msgs (size=300 each), slots=2, size=600
        // - Total: slots=5, size=1500 (within limits)
        //
        // Insert a large msg from Author 2 (size=1000):
        // - After insert: slots=6, size=2500. Cache is full, eviction takes place.
        // - Eviction stage #1: Author 2 not overquota, skip
        // - Eviction stage #2: Author 0 overquota, evict 1 message
        //   + Now Author 0 is within size and slot quota.
        //   + Cache total: slots=5, size=2200 (still full)
        // - Eviction stage #3: not effective as no key is expired
        // - Eviction stage #4: randomly evict 1 message, then cache is not full
        //   Resulting cache: slots=5, size=1900 or 1200
        //   (final size depends on which entry gets randomly evicted)

        let mut config = DecoderCacheConfig::default();
        config.p2p_tier.total_slots = 5;
        config.p2p_tier.min_slots_per_author = 2;
        config.p2p_tier.max_total_size_per_author = 1000;

        let mut cache = DecoderCache::new(config);
        assert_eq!(cache.max_total_size(MessageTier::P2P), 2000);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        // Insert 3 small messages (size=300) from Author 0
        for i in 0..3 {
            let app_msg = Bytes::from(vec![i; 300]);
            let symbols = make_symbols(&app_msg, node_id(0), UNIX_TS_MS);
            let res = cache.try_decode(&symbols[0], &context);
            assert!(cache.consistency_breaches().is_empty());
            assert!(matches!(res, Ok(TryDecodeStatus::NeedsMoreSymbols)));
        }
        // Insert 2 small messages (size=300) from Author 1
        for i in 0..2 {
            let app_msg = Bytes::from(vec![10 + i; 300]);
            let symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            let res = cache.try_decode(&symbols[0], &context);
            assert!(cache.consistency_breaches().is_empty());
            assert!(matches!(res, Ok(TryDecodeStatus::NeedsMoreSymbols)));
        }

        assert_eq!(cache.pending_len(MessageTier::P2P), 5);
        assert_eq!(cache.total_size(MessageTier::P2P), 1500);

        // Insert 1 large message (size=1000) from Author 2
        let app_msg = Bytes::from(vec![20; 1000]);
        let symbols = make_symbols(&app_msg, node_id(2), UNIX_TS_MS);
        let res = cache.try_decode(&symbols[0], &context);

        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(
            res,
            Ok(TryDecodeStatus::NeedsMoreSymbols) | Ok(TryDecodeStatus::RejectedByCache)
        ));

        // Eviction should cascade until cache is not full, so we
        // expect two entries evicted.
        assert_eq!(cache.pending_len(MessageTier::P2P), 4);
        // size = 1900 if a small msg is evicted
        // size = 1200 if the large msg is evicted
        assert!(matches!(cache.total_size(MessageTier::P2P), 1900 | 1200));
    }

    #[test]
    fn test_multiple_random_evictions() {
        // Test the scenario where we need multiple random evictions
        // to bring the cache within its limit.
        //
        // Config:
        // - total_slots=10
        // - min_slots_per_author=5
        // - max_total_size_per_author=1000
        // - max_total_size=2000
        //
        // State:
        // - Author 0: 5 small msgs (size=200 each), slots=5, size=1000 (at quota)
        // - Author 1: 5 small msgs (size=200 each), slots=5, size=1000 (at quota)
        // - Total: slots=10, size=2000 (at limit)
        //
        // Insert large msg from Author 2 (size=900):
        // - After insert: slots=11, size=2900. Cache is full, eviction takes place.
        // - Eviction stage #1: Author 2 not overquota, skip
        // - Eviction stage #2: No author overquota, skip
        // - Eviction stage #3: No expired entries, skip
        // - Eviction stage #4: Random eviction needed
        //   - If evict only small msgs: need 5 evictions (5*200=1000) to get to 1900
        //   - If evict the large msg: need 1 eviction (900) to get to 2000 (at quota)
        //   - Or evict a mix of small and large msgs

        let mut config = DecoderCacheConfig::default();
        config.p2p_tier.total_slots = 10;
        config.p2p_tier.min_slots_per_author = 5;
        config.p2p_tier.max_total_size_per_author = 1000;

        let mut cache = DecoderCache::new(config);
        assert_eq!(cache.max_total_size(MessageTier::P2P), 2000);
        let context = DecodingContext::new(None, UNIX_TS_MS);

        // Insert 5 small messages (size=200) from Author 0
        for i in 0..5 {
            let app_msg = Bytes::from(vec![i; 200]);
            let symbols = make_symbols(&app_msg, node_id(0), UNIX_TS_MS);
            let res = cache.try_decode(&symbols[0], &context);
            assert!(cache.consistency_breaches().is_empty());
            assert!(matches!(res, Ok(TryDecodeStatus::NeedsMoreSymbols)));
        }

        // Insert 5 small messages (size=200) from Author 1
        for i in 0..5 {
            let app_msg = Bytes::from(vec![10 + i; 200]);
            let symbols = make_symbols(&app_msg, node_id(1), UNIX_TS_MS);
            let res = cache.try_decode(&symbols[0], &context);
            assert!(cache.consistency_breaches().is_empty());
            assert!(matches!(res, Ok(TryDecodeStatus::NeedsMoreSymbols)));
        }

        assert_eq!(cache.pending_len(MessageTier::P2P), 10);
        assert_eq!(cache.total_size(MessageTier::P2P), 2000);

        // Insert 1 large message (size=900) from Author 2
        let app_msg = Bytes::from(vec![20; 900]);
        let symbols = make_symbols(&app_msg, node_id(2), UNIX_TS_MS);
        let res = cache.try_decode(&symbols[0], &context);

        assert!(cache.consistency_breaches().is_empty());
        assert!(matches!(
            res,
            Ok(TryDecodeStatus::NeedsMoreSymbols) | Ok(TryDecodeStatus::RejectedByCache)
        ));

        // The random eviction will loop and can evict multiple
        // entries until cache is not full. The random nature means we
        // could evict either small msg or large msg, resulting in
        // these possible cache sizes/slots combinations.
        assert!(matches!(
            (
                cache.total_size(MessageTier::P2P),
                cache.pending_len(MessageTier::P2P)
            ),
            (1900, 6) | // small=5,large=0 (evicted)
            (1200, 6) | // small=4,large=1 (evicted)
            (1400, 7) | // small=3,large=1 (evicted)
            (1600, 8) | // small=2,large=1 (evicted)
            (1800, 9) | // small=1,large=1 (evicted)
            (2000, 10) // large=1,small=0 (evicted)
        ));
    }

    // after decoding completes, the cache entry must exist in
    // recently_decoded regardless of whether the decoded payload is
    // correct (e.g. matches the claimed app_message_hash). If we
    // simply discard such messages, the same symbols can be reused to
    // re-trigger decoding.
    #[test]
    fn test_hash_mismatch_does_not_evict_cache_entry() {
        let app_message = Bytes::from(vec![1u8; APP_MESSAGE_LEN]);
        let author = node_id(0);
        let mut symbols = make_symbols(&app_message, author, UNIX_TS_MS);

        let wrong_hash = HexBytes([0xAA; 20]);
        for symbol in &mut symbols {
            symbol.app_message_hash = Some(wrong_hash);
        }

        let context = DecodingContext::new(None, UNIX_TS_MS);
        let mut cache = make_cache(10, 10, 10);

        // keep the last symbol for testing
        let decode_count = symbols.len() - 1;
        let res = try_decode_all(&mut cache, &context, symbols.iter().take(decode_count)).unwrap();
        assert_eq!(res.len(), 1); // decoding should success

        // the message should be moved to recently_decoded lru cache
        assert_eq!(cache.recently_decoded_len(), 1);
        assert_eq!(cache.pending_len(MessageTier::P2P), 0);

        // for an unseen symbol, it should return RecentlyDecoded
        let unseen_symbol = symbols.last().unwrap();
        let status = cache.try_decode(unseen_symbol, &context);
        assert!(matches!(status, Ok(TryDecodeStatus::RecentlyDecoded)));

        // for a seen symbol, it should detect duplicate symbol id
        let seen_symbol = symbols.first().unwrap();
        let status = cache.try_decode(seen_symbol, &context);
        assert!(matches!(
            status,
            Err(TryDecodeError::InvalidSymbol(
                InvalidSymbol::DuplicateSymbol { .. }
            ))
        ));

        // if the message has been marked tainted, it should return as such
        cache.mark_tainted(seen_symbol);
        let status = cache.try_decode(seen_symbol, &context);
        assert!(matches!(status, Err(TryDecodeError::MessageTainted)));
    }

    fn try_decode_all<'a>(
        cache: &mut DecoderCache<PT>,
        context: &DecodingContext<PT>,
        symbols: impl Iterator<Item = &'a ValidatedChunk<PT>>,
    ) -> Result<Vec<(NodeId<PT>, Bytes)>, TryDecodeError> {
        let mut decoded = Vec::new();
        for symbol in symbols {
            assert!(cache.consistency_breaches().is_empty());
            if let TryDecodeStatus::Decoded {
                author,
                app_message,
            } = cache.try_decode(symbol, context)?
            {
                decoded.push((author, app_message));
            }
        }
        Ok(decoded)
    }

    // Deterministic splitmix64 so any failure reproduces from its seed.
    fn sm64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    // Randomized adversarial stress of the decoder cache: one byzantine author floods
    // many partial (never-decodable) messages while honest authors send complete ones,
    // symbols interleaved/dropped/duplicated at random. Across every step the universal
    // invariants must hold: no panic, no internal consistency breach, and pending slot
    // and byte counts stay within the configured caps for each tier.
    #[test]
    fn fuzz_byzantine_flood_invariants() {
        let seeds: u64 = std::env::var("RC_FUZZ_SEEDS")
            .ok()
            .and_then(|x| x.parse().ok())
            .unwrap_or(400);
        for seed in 1..=seeds {
            let mut rng = seed.wrapping_mul(0x2545_F491_4F6C_DD1D);

            // Small cache so eviction fires constantly.
            let total_slots = 8 + (sm64(&mut rng) % 9) as usize; // 8..=16
            let mut config = DecoderCacheConfig::default();
            config.p2p_tier.total_slots = total_slots;
            config.p2p_tier.min_slots_per_author = 1 + (sm64(&mut rng) % 3) as usize;
            let mut cache = DecoderCache::new(config);
            let context = DecodingContext::new(None, UNIX_TS_MS);

            // Build a shuffled stream of symbols.
            let mut stream: Vec<ValidatedChunk<PT>> = Vec::new();

            // Honest authors: a handful, each one complete message.
            let honest = 2 + (sm64(&mut rng) % 5) as usize; // 2..=6
            for a in 0..honest {
                let app = Bytes::from(vec![(a as u8).wrapping_add(1); APP_MESSAGE_LEN]);
                stream.extend(make_symbols(&app, node_id(a as u64), UNIX_TS_MS));
            }
            // Byzantine author floods many distinct messages, each missing symbols so it
            // can never finish decoding (keeps pending entries alive to force eviction).
            let byz_id = node_id(1000);
            let byz_msgs = 10 + (sm64(&mut rng) % 40) as usize; // 10..=49
            for m in 0..byz_msgs {
                let app = Bytes::from(vec![0xB0u8.wrapping_add(m as u8); APP_MESSAGE_LEN]);
                let mut syms = make_symbols(&app, byz_id, UNIX_TS_MS);
                // keep only a few symbols (< MIN_DECODABLE_SYMBOLS) -> never decodable
                let keep = (sm64(&mut rng) % (MIN_DECODABLE_SYMBOLS as u64 - 1)).max(1) as usize;
                syms.truncate(keep);
                stream.extend(syms);
            }

            // Fisher-Yates shuffle, then inject random duplicates.
            for i in (1..stream.len()).rev() {
                let j = (sm64(&mut rng) as usize) % (i + 1);
                stream.swap(i, j);
            }
            let mut feed: Vec<ValidatedChunk<PT>> = Vec::with_capacity(stream.len());
            for s in &stream {
                feed.push(s.clone());
                if sm64(&mut rng) % 7 == 0 {
                    feed.push(s.clone()); // duplicate symbol
                }
            }

            for sym in &feed {
                // Panics here (unwrap/index/overflow) fail the test.
                let _ = cache.try_decode(sym, &context);

                // Invariant 1: internal structures stay consistent.
                let breaches = cache.consistency_breaches();
                assert!(
                    breaches.is_empty(),
                    "seed {seed}: consistency breach: {breaches:?}"
                );
                // Invariant 2: never exceed the configured slot cap.
                let pending = cache.pending_len(MessageTier::P2P);
                assert!(
                    pending <= total_slots,
                    "seed {seed}: pending {pending} > total_slots {total_slots}"
                );
                // Invariant 3: never exceed the configured byte cap for the tier.
                assert!(
                    cache.total_size(MessageTier::P2P) <= cache.max_total_size(MessageTier::P2P),
                    "seed {seed}: tier total_size exceeded max_total_size"
                );
            }
        }
    }
}
