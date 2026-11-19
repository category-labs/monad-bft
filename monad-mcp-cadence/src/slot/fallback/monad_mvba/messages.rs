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

//! Wire messages of the MVBA. Every vote is a distinct type, so each gets its
//! own signing domain, and every one is scoped by `(id, view)`

use std::marker::PhantomData;

use alloy_rlp::{Decodable, Encodable, RlpDecodableWrapper, RlpEncodable, RlpEncodableWrapper};
use bytes::Bytes;
use monad_mcp_common::{
    rlp::{RlpNone, RlpOption},
    spec::KeyPair as _,
};

use super::{
    super::{
        super::types::{
            IsVote, KeyPair, PubKey, RepeatUntil, Signature, Slot, ValidatorData, VoteMsg,
        },
        FallbackView, IdOf, MvbaEntries, MvbaKind, MvbaScope, SlotKind, Votable,
    },
    block_store::{BlockRequestMsg, BlockResponseMsg},
    certificates::{FallbackCommitQc, PrepareQc, TimeoutCertificate},
};
use crate::spec::vote::{SigningDomain, assert_signing_prefix, signing_bytes_of};

#[derive(Clone, PartialEq, Eq, Hash, Debug, derive_more::From)]
pub enum MvbaMessage<V: Votable> {
    #[from]
    PrePrepare(PrePrepareMsg<V>),
    #[from]
    Prepare(PrepareVoteMsg<V::Entries>),
    #[from]
    Commit(CommitVoteMsg<V::Entries>),
    #[from]
    Timeout(TimeoutMsg<V::Entries>),
    /// So a validator that missed the votes it aggregates can still decide
    #[from]
    CommitQc(FallbackCommitQc<V::Entries>),
    #[from]
    BlockRequest(BlockRequestMsg<V::Entries>),
    #[from]
    BlockResponse(BlockResponseMsg<V>),
    /// `TC_{slot, v}` on its own, so a view can be left without a proposal
    #[from]
    Tc(TimeoutCertificate<V::Entries>),
}

impl<V: Votable> MvbaMessage<V> {
    pub fn id(&self) -> IdOf<V::Entries> {
        match self {
            Self::PrePrepare(msg) => msg.id,
            Self::Prepare(msg) => msg.scope.id,
            Self::Commit(msg) => msg.scope.id,
            Self::Timeout(msg) => msg.id(),
            Self::CommitQc(qc) => qc.scope.id,
            Self::BlockRequest(msg) => msg.id,
            Self::BlockResponse(msg) => msg.id,
            Self::Tc(tc) => tc.id,
        }
    }
}

/// The slot fallback signs under the four `mvba-*` domains of this module
impl MvbaKind for SlotKind {
    type Id = Slot;
    type PrePrepareDomain = PrePrepareDomain;
    type PrepareDomain = PrepareVoteDomain;
    type CommitDomain = FallbackCommitVoteDomain;
    type TimeoutDomain = TimeoutVoteDomain;

    fn leader_seed(slot: Slot) -> u64 {
        slot.get()
    }

    fn commit_qc_repeat(slot: Slot) -> Option<RepeatUntil> {
        Some(RepeatUntil::CapAdvanced(slot))
    }
}

/// `⟨Prepare, id, v, entries(x)⟩`
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodableWrapper, RlpDecodableWrapper)]
pub struct PrepareVote<E>(pub E);

pub struct PrepareVoteDomain;
const _: () = assert_signing_prefix::<PrepareVoteDomain>();

impl SigningDomain for PrepareVoteDomain {
    const PREFIX: &'static [u8] = b"\x1Dmonad/cadence/mvba-prepare/1\n";
}

impl<E: MvbaEntries> IsVote for PrepareVote<E> {
    type Scope = MvbaScope<IdOf<E>>;
    type SigningDomain = <E::Kind as MvbaKind>::PrepareDomain;
}

pub(crate) type PrepareVoteMsg<E> = VoteMsg<PrepareVote<E>>;

/// `⟨Commit, id, v, entries(x)⟩`
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodableWrapper, RlpDecodableWrapper)]
pub struct FallbackCommitVote<E>(pub(crate) E);

pub struct FallbackCommitVoteDomain;
const _: () = assert_signing_prefix::<FallbackCommitVoteDomain>();

impl SigningDomain for FallbackCommitVoteDomain {
    const PREFIX: &'static [u8] = b"\x1Cmonad/cadence/mvba-commit/1\n";
}

impl<E: MvbaEntries> IsVote for FallbackCommitVote<E> {
    type Scope = MvbaScope<IdOf<E>>;
    type SigningDomain = <E::Kind as MvbaKind>::CommitDomain;
}

pub(crate) type CommitVoteMsg<E> = VoteMsg<FallbackCommitVote<E>>;

/// The signed part of a timeout: the *view* of the prepare certificate the
/// sender carries, not the certificate, so timeouts holding the same lock sign
/// identical bytes and aggregate
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct TimeoutVote<E> {
    /// [`FallbackView::GENESIS`] when the sender holds none
    pub high_prep_view: FallbackView,
    // never on the wire: the entries type fixes the scope and signing domain
    _entries: PhantomData<E>,
}

impl<E> TimeoutVote<E> {
    pub(crate) fn new(high_prep_view: FallbackView) -> Self {
        Self {
            high_prep_view,
            _entries: PhantomData,
        }
    }
}

pub struct TimeoutVoteDomain;
const _: () = assert_signing_prefix::<TimeoutVoteDomain>();

impl SigningDomain for TimeoutVoteDomain {
    const PREFIX: &'static [u8] = b"\x1Dmonad/cadence/mvba-timeout/1\n";
}

impl<E: MvbaEntries> IsVote for TimeoutVote<E> {
    type Scope = MvbaScope<IdOf<E>>;
    type SigningDomain = <E::Kind as MvbaKind>::TimeoutDomain;
}

/// `⟨Timeout, id, v, PrepQC_i, σ_i⟩`
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodable)]
#[rlp(trailing)]
pub struct TimeoutMsg<E: MvbaEntries> {
    pub vote: VoteMsg<TimeoutVote<E>>,
    pub high_prep_qc: Option<PrepareQc<E>>,
}

impl<E: MvbaEntries> TimeoutMsg<E> {
    pub(crate) fn new_signed(
        id: IdOf<E>,
        view: FallbackView,
        high_prep_qc: Option<PrepareQc<E>>,
        key: &KeyPair,
    ) -> Self {
        let vote = TimeoutVote::new(
            high_prep_qc
                .as_ref()
                .map_or(FallbackView::GENESIS, |qc| qc.scope.view),
        );

        Self {
            vote: VoteMsg::new_signed(MvbaScope::new(id, view), vote, key),
            high_prep_qc,
        }
    }

    pub(crate) fn id(&self) -> IdOf<E> {
        self.vote.scope.id
    }

    pub fn view(&self) -> FallbackView {
        self.vote.scope.view
    }

    /// Whether the claim in the signed digest is backed by what rides along
    pub(crate) fn is_well_formed(&self) -> bool {
        let high_prep_view = self.vote.vote.high_prep_view;
        let Some(qc) = &self.high_prep_qc else {
            return high_prep_view == FallbackView::GENESIS;
        };
        let MvbaScope {
            id: qc_id,
            view: qc_view,
        } = qc.scope;
        qc_id == self.id()
            // view 0 has no certificate, so this also rejects one
            // carried unclaimed
            && qc_view == high_prep_view
            // a validator may hold a certificate of the view it is
            // abandoning, but never of a later one
            && qc_view <= self.view()
    }

    /// Whether the certificate that rides along verifies
    pub(crate) fn is_valid(&self, validator_data: &ValidatorData) -> bool {
        self.high_prep_qc
            .as_ref()
            .is_none_or(|qc| qc.verify(validator_data))
    }
}

impl<E> Decodable for TimeoutMsg<E>
where
    E: MvbaEntries + Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let vote = VoteMsg::<TimeoutVote<E>>::decode(&mut payload)?;
        let high_prep_qc = match payload.is_empty() {
            true => None,
            false => Some(PrepareQc::<E>::decode(&mut payload)?),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        let msg = Self { vote, high_prep_qc };
        if !msg.is_well_formed() {
            return Err(alloy_rlp::Error::Custom(
                "timeout claim and certificate disagree",
            ));
        }
        Ok(msg)
    }
}

/// `⟨Pre-Prepare, id, v, x, J, σ_l⟩`: the leader's proposal for view `v`
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct PrePrepareMsg<V: Votable> {
    pub id: IdOf<V::Entries>,
    pub view: FallbackView,
    pub value: V,
    /// `J`: `TC_{id, v-1}`, absent exactly in view 1
    pub tc: Option<TimeoutCertificate<V::Entries>>,
    /// The leader's signature over `⟨Pre-Prepare, id, v, H(entries(x)), J⟩`

    /// TODO: only the expensive aggregatable signature is available in cadence
    /// now. we need to replace this signature with the identity/integrity one
    pub signature: Signature,
}

impl<V: Votable> PrePrepareMsg<V> {
    pub fn new_signed(
        id: IdOf<V::Entries>,
        view: FallbackView,
        value: V,
        tc: Option<TimeoutCertificate<V::Entries>>,
        key: &KeyPair,
    ) -> Self {
        let signature = key.sign(&signed_bytes(id, view, &value, tc.as_ref()));

        Self {
            id,
            view,
            value,
            tc,
            signature,
        }
    }

    pub(crate) fn verify_signature(&self, leader_pubkey: &PubKey) -> bool {
        use monad_mcp_common::spec::Signature as _;

        let data = signed_bytes(self.id, self.view, &self.value, self.tc.as_ref());
        self.signature.verify(&data, leader_pubkey)
    }

    /// `J` fits the view, and the value keeps the lock `J` names, if any
    pub(crate) fn is_well_formed(&self) -> bool {
        let justified = match &self.tc {
            None => self.view == FallbackView::FIRST,
            Some(tc) => {
                self.view != FallbackView::FIRST && tc.id == self.id && tc.view.next() == self.view
            }
        };

        let keeps_lock = self
            .tc
            .as_ref()
            .and_then(|tc| tc.lock())
            .is_none_or(|lock| self.value.entries() == *lock);

        justified && keeps_lock
    }
}

pub struct PrePrepareDomain;
const _: () = assert_signing_prefix::<PrePrepareDomain>();

impl SigningDomain for PrePrepareDomain {
    const PREFIX: &'static [u8] = b"\x21monad/cadence/mvba-pre-prepare/1\n";
}

/// The value is covered by its entries alone, beside the timeout certificate;
/// whatever certificates the value carries are self-certifying
fn signed_bytes<V: Votable>(
    id: IdOf<V::Entries>,
    view: FallbackView,
    value: &V,
    tc: Option<&TimeoutCertificate<V::Entries>>,
) -> Bytes {
    let tc: &dyn Encodable = match tc {
        Some(tc) => tc,
        None => &RlpNone,
    };
    signing_bytes_of::<<<V::Entries as MvbaEntries>::Kind as MvbaKind>::PrePrepareDomain>(&[
        &id,
        &view,
        &value.entries(),
        tc,
    ])
}

impl<V: Votable> Encodable for MvbaMessage<V>
where
    V: Encodable,
    V::Entries: Encodable,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        match self {
            Self::PrePrepare(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::Prepare(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::Commit(message) => {
                let fields: [&dyn Encodable; 2] = [&3u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::Timeout(message) => {
                let fields: [&dyn Encodable; 2] = [&4u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::CommitQc(message) => {
                let fields: [&dyn Encodable; 2] = [&5u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::BlockRequest(message) => {
                let fields: [&dyn Encodable; 2] = [&6u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::BlockResponse(message) => {
                let fields: [&dyn Encodable; 2] = [&7u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
            Self::Tc(message) => {
                let fields: [&dyn Encodable; 2] = [&8u8, message];
                alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
            }
        }
    }

    fn length(&self) -> usize {
        match self {
            Self::PrePrepare(message) => {
                let fields: [&dyn Encodable; 2] = [&1u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::Prepare(message) => {
                let fields: [&dyn Encodable; 2] = [&2u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::Commit(message) => {
                let fields: [&dyn Encodable; 2] = [&3u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::Timeout(message) => {
                let fields: [&dyn Encodable; 2] = [&4u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::CommitQc(message) => {
                let fields: [&dyn Encodable; 2] = [&5u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::BlockRequest(message) => {
                let fields: [&dyn Encodable; 2] = [&6u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::BlockResponse(message) => {
                let fields: [&dyn Encodable; 2] = [&7u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
            Self::Tc(message) => {
                let fields: [&dyn Encodable; 2] = [&8u8, message];
                alloy_rlp::list_length::<_, dyn Encodable>(&fields)
            }
        }
    }
}

impl<V: Votable> Decodable for MvbaMessage<V>
where
    V: Decodable,
    V::Entries: Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match <u8 as Decodable>::decode(&mut payload)? {
            1 => Self::PrePrepare(<PrePrepareMsg<V> as Decodable>::decode(&mut payload)?),
            2 => Self::Prepare(<PrepareVoteMsg<V::Entries> as Decodable>::decode(
                &mut payload,
            )?),
            3 => Self::Commit(<CommitVoteMsg<V::Entries> as Decodable>::decode(
                &mut payload,
            )?),
            4 => Self::Timeout(<TimeoutMsg<V::Entries> as Decodable>::decode(&mut payload)?),
            5 => Self::CommitQc(<FallbackCommitQc<V::Entries> as Decodable>::decode(
                &mut payload,
            )?),
            6 => Self::BlockRequest(<BlockRequestMsg<V::Entries> as Decodable>::decode(
                &mut payload,
            )?),
            7 => Self::BlockResponse(<BlockResponseMsg<V> as Decodable>::decode(&mut payload)?),
            8 => Self::Tc(<TimeoutCertificate<V::Entries> as Decodable>::decode(
                &mut payload,
            )?),
            _ => return Err(alloy_rlp::Error::Custom("unknown MvbaMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

// Alloy's derives add codec bounds on V, but the carried TC also needs a
// codec for V::Entries. A codec bound on V does not imply one on its
// associated entries type, so these manual implementations supply that bound
// without requiring it on the struct definition.
impl<V: Votable> Encodable for PrePrepareMsg<V>
where
    V: Encodable,
    V::Entries: Encodable,
{
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        let fields: [&dyn Encodable; 5] = [
            &self.id,
            &self.view,
            &self.value,
            &RlpOption(self.tc.as_ref()),
            &self.signature,
        ];
        alloy_rlp::encode_list::<_, dyn Encodable>(&fields, out);
    }

    fn length(&self) -> usize {
        let fields: [&dyn Encodable; 5] = [
            &self.id,
            &self.view,
            &self.value,
            &RlpOption(self.tc.as_ref()),
            &self.signature,
        ];
        alloy_rlp::list_length::<_, dyn Encodable>(&fields)
    }
}

impl<V: Votable> Decodable for PrePrepareMsg<V>
where
    V: Decodable,
    V::Entries: Decodable,
{
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = Self {
            id: <IdOf<V::Entries> as Decodable>::decode(&mut payload)?,
            view: <FallbackView as Decodable>::decode(&mut payload)?,
            value: <V as Decodable>::decode(&mut payload)?,
            tc: RlpOption::decode(&mut payload)?.into_inner(),
            signature: <Signature as Decodable>::decode(&mut payload)?,
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        if !result.is_well_formed() {
            return Err(alloy_rlp::Error::Custom(
                "justification does not fit the view",
            ));
        }
        Ok(result)
    }
}

// Alloy 0.3.12's wrapper decoder derive only constructs tuple newtypes.
// Keep both wrapper codecs manual for this named-field struct.
impl<E> Encodable for TimeoutVote<E> {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        self.high_prep_view.encode(out);
    }

    fn length(&self) -> usize {
        self.high_prep_view.length()
    }
}

impl<E> Decodable for TimeoutVote<E> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        Ok(Self::new(<FallbackView as Decodable>::decode(buf)?))
    }
}

#[cfg(test)]
mod signing_tests {
    use super::{
        super::{super::super::types::Slot, test_helpers as h},
        *,
    };

    /// The leader's signature covers the timeout certificate that justifies
    /// its view, so another certificate -- valid, but naming a different lock
    /// -- does not carry it
    #[test]
    fn a_pre_prepare_signature_covers_its_justifying_certificate() {
        let validators = h::validator_data();
        let block = h::metablock(1, &validators);
        let lock = h::prepare_qc(h::view(1), &block.entries(), &validators);
        let locked = h::timeout_certificate(h::view(1), Some(lock), &validators);
        let unlocked = h::timeout_certificate(h::view(1), None, &validators);
        let leader = h::leader_of(h::view(2));

        let msg = h::PrePrepareMsg::new_signed(
            h::SLOT,
            h::view(2),
            block,
            Some(locked),
            &leader.keypair(),
        );
        assert!(msg.verify_signature(&leader.keypair().pubkey()));
        assert!(
            signed_bytes(msg.id, msg.view, &msg.value, msg.tc.as_ref())
                .starts_with(PrePrepareDomain::PREFIX)
        );

        let swapped = h::PrePrepareMsg {
            tc: Some(unlocked),
            ..msg
        };
        assert!(!swapped.verify_signature(&leader.keypair().pubkey()));
    }

    fn signing_prefixes<K: MvbaKind>() -> [&'static [u8]; 4] {
        [
            <K::PrePrepareDomain as SigningDomain>::PREFIX,
            <K::PrepareDomain as SigningDomain>::PREFIX,
            <K::CommitDomain as SigningDomain>::PREFIX,
            <K::TimeoutDomain as SigningDomain>::PREFIX,
        ]
    }

    /// No signature of the slot kind can be read as another of its messages
    #[test]
    fn the_slot_kind_signs_under_distinct_prefixes() {
        let prefixes = signing_prefixes::<SlotKind>();
        for (i, prefix) in prefixes.iter().enumerate() {
            assert!(!prefixes[..i].contains(prefix));
        }
    }

    const PREPARE_SIGNED: &str = concat!(
        "1d6d6f6e61642f636164656e63652f6d7662612d707265706172652f310af84bc20702f846e201a0",
        "640000000000000000000000000000000000000000000000ca921c003c6a84a9e201a06500000000",
        "000000000000000000000000000000000000001247f49ada4dbc84",
    );
    const COMMIT_SIGNED: &str = concat!(
        "1c6d6f6e61642f636164656e63652f6d7662612d636f6d6d69742f310af84bc20702f846e201a064",
        "0000000000000000000000000000000000000000000000ca921c003c6a84a9e201a0650000000000",
        "0000000000000000000000000000000000001247f49ada4dbc84",
    );
    const TIMEOUT_SIGNED: &str =
        "1d6d6f6e61642f636164656e63652f6d7662612d74696d656f75742f310ac4c2070201";
    const PRE_PREPARE_SIGNED: &str = concat!(
        "216d6f6e61642f636164656e63652f6d7662612d7072652d707265706172652f310af84b0701f846",
        "e201a0640000000000000000000000000000000000000000000000ca921c003c6a84a9e201a06500",
        "000000000000000000000000000000000000000000001247f49ada4dbc84c0",
    );
    const PRE_PREPARE_WITH_TC_SIGNED: &str = concat!(
        "216d6f6e61642f636164656e63652f6d7662612d7072652d707265706172652f310af8c60702f846",
        "e201a0640000000000000000000000000000000000000000000000ca921c003c6a84a9e201a06500",
        "000000000000000000000000000000000000000000001247f49ada4dbc84f87a0701d6d501d30788",
        "1c57adcda632ac6b88e33ce79ae940238df85fc20701f846e201a064000000000000000000000000",
        "0000000000000000000000ca921c003c6a84a9e201a0650000000000000000000000000000000000",
        "0000000000001247f49ada4dbc84d307888b5abde2773012ed889986837f7bb0b20b",
    );

    /// What each signature covers in slot 7, as hex. A refactor must leave the
    /// literals alone
    #[test]
    fn the_signed_bytes_are_pinned() {
        let validators = h::validator_data();
        let block = h::metablock(1, &validators);
        let entries = block.entries();
        let scope = MvbaScope::new(Slot(7), h::view(2));
        let lock = h::strong_qc(
            MvbaScope::new(Slot(7), h::view(1)),
            PrepareVote(entries.clone()),
            &h::quorum(),
            &validators,
        );
        let tc = h::timeout_certificate_in(Slot(7), h::view(1), Some(lock), &validators);
        let timeout = h::TimeoutVote::new(h::view(1));

        let cases = [
            (
                "prepare",
                PrepareVote(entries.clone()).signing_bytes(&scope),
                PREPARE_SIGNED,
            ),
            (
                "commit",
                FallbackCommitVote(entries).signing_bytes(&scope),
                COMMIT_SIGNED,
            ),
            ("timeout", timeout.signing_bytes(&scope), TIMEOUT_SIGNED),
            (
                "pre-prepare",
                signed_bytes(Slot(7), h::view(1), &block, None),
                PRE_PREPARE_SIGNED,
            ),
            (
                "pre-prepare with tc",
                signed_bytes(Slot(7), h::view(2), &block, Some(&tc)),
                PRE_PREPARE_WITH_TC_SIGNED,
            ),
        ];
        for (case, signed, golden) in cases {
            assert_eq!(hex::encode(signed), golden, "{case}");
        }
    }
}

#[cfg(test)]
mod rlp_tests {
    use super::{
        super::{
            super::{
                super::{super::test_utils::assert_roundtrip, types::Lanes},
                Entry, Metablock,
            },
            test_helpers as h,
        },
        *,
    };

    #[test]
    fn every_mvba_variant_and_optional_certificate_roundtrips() {
        type M = MvbaMessage<Metablock>;
        let validators = h::validator_data();
        let block = h::mixed_evidence_metablock(7, &validators);
        let entries = block.entries();
        let key = h::nodes()[0].keypair();
        let qc = h::prepare_qc(h::view(1), &entries, &validators);
        let fast_block = h::metablock(7, &validators);
        // Cover view-1 proposals, votes, and block exchange.
        let mut messages = vec![
            h::pre_prepare(h::view(1), &fast_block, None).1,
            h::pre_prepare(h::view(1), &block, None).1,
            M::Prepare(VoteMsg::new_signed(
                MvbaScope::new(h::SLOT, h::view(1)),
                PrepareVote(entries.clone()),
                &key,
            )),
            M::Commit(VoteMsg::new_signed(
                MvbaScope::new(h::SLOT, h::view(1)),
                FallbackCommitVote(entries.clone()),
                &key,
            )),
            M::CommitQc(h::strong_qc(
                MvbaScope::new(h::SLOT, h::view(1)),
                FallbackCommitVote(entries.clone()),
                &h::quorum(),
                &validators,
            )),
            h::block_request(&entries),
            h::block_response(block.clone()),
        ];
        // Exercise absent/present prepare QCs in timeouts and timeout certificates.
        for lock in [None, Some(qc)] {
            let tc = h::timeout_certificate(h::view(1), lock.clone(), &validators);
            assert!(assert_roundtrip(&tc).verify(&validators));
            messages.push(h::pre_prepare(h::view(2), &block, Some(tc.clone())).1);
            messages.push(M::Tc(tc));
            messages.push(M::Timeout(TimeoutMsg::new_signed(
                h::SLOT,
                h::view(1),
                lock,
                &key,
            )));
        }
        // Check every variant's round trip and that signed evidence still verifies.
        for message in messages {
            let decoded = assert_roundtrip(&message);
            match decoded {
                M::PrePrepare(p) => {
                    assert!(p.verify_signature(&h::leader_of(p.view).keypair().pubkey()))
                }
                M::Timeout(t) => assert!(t.is_valid(&validators)),
                M::CommitQc(qc) => assert!(qc.verify(&validators)),
                M::Tc(tc) => assert!(tc.verify(&validators)),
                _ => {}
            }
        }
    }

    #[test]
    fn mvba_wrappers_and_unknown_tags() {
        let scope = MvbaScope::new(Slot(7), h::view(1));
        assert_eq!(alloy_rlp::encode(scope), [0xc2, 7, 1]);
        assert_roundtrip(&scope);
        let entries = Lanes::new(0, |_| Entry::Negative);
        assert_eq!(
            alloy_rlp::encode(PrepareVote::<<Metablock as Votable>::Entries>(
                entries.clone()
            )),
            [0xc0]
        );
        assert_eq!(
            alloy_rlp::encode(FallbackCommitVote::<<Metablock as Votable>::Entries>(
                entries
            )),
            [0xc0]
        );
        assert_eq!(alloy_rlp::encode(h::TimeoutVote::new(h::view(1))), [1]);
        assert!(alloy_rlp::decode_exact::<MvbaMessage<Metablock>>(&[0xc1, 9]).is_err());
    }

    const PRE_PREPARE: &str = concat!(
        "f89401f89182012c01f87ef83d03f83ac28080e201a0bc0200000000000000000000000000000000",
        "000000000000139c73c3ecc58648d3078886046a68ff23e1b18835367d65d5c70a32f83d01f83ac2",
        "8001e201a0bd0200000000000000000000000000000000000000000000e67d64b67f1721a3d30788",
        "e57cbabb00fe13968871db941c4fcbc6f8c0cb01881c59d4c930947b7e80",
    );
    const PRE_PREPARE_WITH_TC: &str = concat!(
        "f9011601f9011282012c02f87ef83d03f83ac28080e201a0bc020000000000000000000000000000",
        "0000000000000000139c73c3ecc58648d3078886046a68ff23e1b18835367d65d5c70a32f83d01f8",
        "3ac28001e201a0bd0200000000000000000000000000000000000000000000e67d64b67f1721a3d3",
        "0788e57cbabb00fe13968871db941c4fcbc6f8f880f87e82012c01d6d501d307885c8b9107af7d95",
        "69885f23715bc6c59e2ff861c482012c01f846e201a0bc0200000000000000000000000000000000",
        "000000000000139c73c3ecc58648e201a0bd02000000000000000000000000000000000000000000",
        "00e67d64b67f1721a3d30788bd9307beeaaf9aa188b3fcb151d0f30817cb0288c3327aa2e367ba55",
        "80",
    );
    const PREPARE: &str = concat!(
        "f85c02f859c482012c01f846e201a0bc020000000000000000000000000000000000000000000013",
        "9c73c3ecc58648e201a0bd0200000000000000000000000000000000000000000000e67d64b67f17",
        "21a3cb8088bd9307beeaaf9aa180",
    );
    const COMMIT: &str = concat!(
        "f85c03f859c482012c01f846e201a0bc020000000000000000000000000000000000000000000013",
        "9c73c3ecc58648e201a0bd0200000000000000000000000000000000000000000000e67d64b67f17",
        "21a3cb8088ddc1e5f6ff93f83b80",
    );
    const TIMEOUT: &str = "d504d3d2c482012c0180cb8088a4012f376f026cf480";
    const TIMEOUT_WITH_LOCK: &str = concat!(
        "f87904f876d2c482012c0101cb80885c8b9107af7d956980f861c482012c01f846e201a0bc020000",
        "0000000000000000000000000000000000000000139c73c3ecc58648e201a0bd0200000000000000",
        "000000000000000000000000000000e67d64b67f1721a3d30788bd9307beeaaf9aa188b3fcb151d0",
        "f30817",
    );
    const COMMIT_QC: &str = concat!(
        "f86405f861c482012c01f846e201a0bc020000000000000000000000000000000000000000000013",
        "9c73c3ecc58648e201a0bd0200000000000000000000000000000000000000000000e67d64b67f17",
        "21a3d30788ddc1e5f6ff93f83b889a085faeb4a6865e",
    );
    const BLOCK_REQUEST: &str = concat!(
        "f84e06f84b82012cf846e201a0bc0200000000000000000000000000000000000000000000139c73",
        "c3ecc58648e201a0bd0200000000000000000000000000000000000000000000e67d64b67f1721a3",
    );
    const BLOCK_RESPONSE: &str = concat!(
        "f88607f88382012cf87ef83d03f83ac28080e201a0bc020000000000000000000000000000000000",
        "0000000000139c73c3ecc58648d3078886046a68ff23e1b18835367d65d5c70a32f83d01f83ac280",
        "01e201a0bd0200000000000000000000000000000000000000000000e67d64b67f1721a3d30788e5",
        "7cbabb00fe13968871db941c4fcbc6f8",
    );
    const TC: &str = "dd08db82012c01d6d580d30788a4012f376f026cf488b0d0bba0dfc9e309";
    const TC_WITH_LOCK: &str = concat!(
        "f88108f87e82012c01d6d501d307885c8b9107af7d9569885f23715bc6c59e2ff861c482012c01f8",
        "46e201a0bc0200000000000000000000000000000000000000000000139c73c3ecc58648e201a0bd",
        "0200000000000000000000000000000000000000000000e67d64b67f1721a3d30788bd9307beeaaf",
        "9aa188b3fcb151d0f30817",
    );

    /// Every variant as it is on the wire today in slot 300, as hex. A refactor
    /// must leave the literals alone
    #[test]
    fn the_wire_bytes_of_every_mvba_variant_are_pinned() {
        type M = MvbaMessage<Metablock>;
        let validators = h::validator_data();
        let block = h::mixed_evidence_metablock(7, &validators);
        let entries = block.entries();
        let key = h::nodes()[0].keypair();
        // a multiple of the cluster size, so `h::leader_of` holds in it too
        let slot = Slot(300);
        let scope = MvbaScope::new(slot, h::view(1));
        let lock = h::prepare_qc_in(slot, h::view(1), &entries, &validators);
        let unlocked = h::timeout_certificate_in(slot, h::view(1), None, &validators);
        let locked = h::timeout_certificate_in(slot, h::view(1), Some(lock.clone()), &validators);
        let prepare = VoteMsg::new_signed(scope, PrepareVote(entries.clone()), &key);
        let commit = VoteMsg::new_signed(scope, FallbackCommitVote(entries.clone()), &key);
        let commit_qc = h::strong_qc(
            scope,
            FallbackCommitVote(entries.clone()),
            &h::quorum(),
            &validators,
        );
        let cases = [
            (
                "pre-prepare",
                M::PrePrepare(PrePrepareMsg::new_signed(
                    slot,
                    h::view(1),
                    block.clone(),
                    None,
                    &h::leader_of(h::view(1)).keypair(),
                )),
                PRE_PREPARE,
            ),
            (
                "pre-prepare with tc",
                M::PrePrepare(PrePrepareMsg::new_signed(
                    slot,
                    h::view(2),
                    block.clone(),
                    Some(locked.clone()),
                    &h::leader_of(h::view(2)).keypair(),
                )),
                PRE_PREPARE_WITH_TC,
            ),
            ("prepare", M::Prepare(prepare), PREPARE),
            ("commit", M::Commit(commit), COMMIT),
            (
                "timeout",
                M::Timeout(TimeoutMsg::new_signed(slot, h::view(1), None, &key)),
                TIMEOUT,
            ),
            (
                "timeout with lock",
                M::Timeout(TimeoutMsg::new_signed(slot, h::view(1), Some(lock), &key)),
                TIMEOUT_WITH_LOCK,
            ),
            ("commit qc", M::CommitQc(commit_qc), COMMIT_QC),
            (
                "block request",
                h::block_request_in(slot, &entries),
                BLOCK_REQUEST,
            ),
            (
                "block response",
                h::block_response_in(slot, block),
                BLOCK_RESPONSE,
            ),
            ("tc", M::Tc(unlocked), TC),
            ("tc with lock", M::Tc(locked), TC_WITH_LOCK),
        ];
        for (case, message, golden) in cases {
            assert_eq!(hex::encode(alloy_rlp::encode(&message)), golden, "{case}");
            let bytes = hex::decode(golden).expect("the literal is hex");
            let decoded = alloy_rlp::decode_exact::<M>(&bytes);
            if let Ok(M::PrePrepare(proposal)) = &decoded {
                let leader = h::leader_of(proposal.view).keypair().pubkey();
                assert!(proposal.verify_signature(&leader), "{case}");
            }
            assert_eq!(decoded, Ok(message), "{case}");
        }
    }
}
