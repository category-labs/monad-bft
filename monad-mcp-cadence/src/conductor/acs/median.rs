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

use std::{collections::VecDeque, convert::Infallible, sync::Arc};

use super::{
    Acs, AcsOutput, DeadlineProposal, WindowDecision,
    types::{Timestamp, ValidatorData, ValidatorIndex, ValidatorMap, WindowId},
};

/// A single-round ACS protocol that decides on median of all
/// received messages after receiving all proposals.
pub struct MedianAcs<V> {
    window: WindowId,
    prev_deadline: Option<Timestamp>,
    proposals: ValidatorMap<V>,
    outbox: VecDeque<AcsOutput<V, Infallible>>,
    decision: Option<MedianDecision>,
}

/// The median deadline. It is unauthenticated, so it verifies trivially
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MedianDecision {
    pub window: WindowId,
    pub prev_first_deadline: Timestamp,
    pub first_deadline: Timestamp,
}

impl Acs for MedianAcs<Timestamp> {
    type Input = DeadlineProposal;
    type Decision = MedianDecision;
    type Message = Timestamp;
    type Timer = Infallible;
    type Context = Arc<ValidatorData>;

    fn new(val_data: &Arc<ValidatorData>, window: WindowId) -> Self {
        use crate::spec::validator::ValidatorData as _;

        let num_validators = val_data.len();
        assert!(num_validators > 0);

        Self {
            window,
            prev_deadline: None,
            proposals: ValidatorMap::new(num_validators),
            decision: None,
            outbox: Default::default(),
        }
    }

    fn decision(&self) -> Option<&MedianDecision> {
        self.decision.as_ref()
    }

    fn propose(&mut self, input: DeadlineProposal) {
        self.prev_deadline = Some(input.prev_deadline);
        self.outbox.push_back(AcsOutput::Broadcast(input.deadline));
    }

    fn handle_message(&mut self, sender: ValidatorIndex, message: Timestamp) {
        if self.decision.is_some() {
            return;
        }

        self.proposals.insert(sender, message);
        if self.proposals.len() < self.proposals.cap() {
            return;
        }
        // own proposal is among them, so the local propose has happened
        let Some(prev_first_deadline) = self.prev_deadline else {
            return;
        };

        // we've seen all proposals, decide on the median value
        let mut values = Vec::with_capacity(self.proposals.cap());
        for index in self.proposals.keys().iter() {
            values.extend(self.proposals.remove(index));
        }
        values.sort();

        let median_idx = values.len() / 2;
        // safety: |valset| != 0 as asserted on creation
        let first_deadline = values.swap_remove(median_idx);
        self.decision = Some(MedianDecision {
            window: self.window,
            prev_first_deadline,
            first_deadline,
        });
    }

    fn handle_timer(&mut self, timer: Infallible) {
        match timer {}
    }

    fn abandon(&mut self) {}

    fn poll(&mut self) -> Option<AcsOutput<Timestamp, Infallible>> {
        self.outbox.pop_front()
    }
}

impl WindowDecision for MedianDecision {
    type Context = Arc<ValidatorData>;

    fn window(&self) -> WindowId {
        self.window
    }

    fn prev_first_deadline(&self) -> Timestamp {
        self.prev_first_deadline
    }

    fn first_deadline(&self, _val_data: &Self::Context) -> Timestamp {
        self.first_deadline
    }

    fn verify(&self, _val_data: &Self::Context) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use monad_mcp_common::spec::KeyPair as _;

    use super::{
        super::types::{NodeId, Stake},
        *,
    };
    use crate::spec::validator::ValidatorData as _;

    fn context(validators: &[NodeId]) -> Arc<ValidatorData> {
        let valset = validators
            .iter()
            .map(|validator| (*validator, Stake::from(1)))
            .collect::<HashMap<_, _>>();
        let mapping = validators
            .iter()
            .map(|validator| (*validator, validator.keypair().pubkey()))
            .collect::<HashMap<_, _>>();
        Arc::new(ValidatorData::new(valset, mapping))
    }

    #[test]
    fn decides_median_proposal() {
        let validators = [NodeId::dummy(1), NodeId::dummy(2), NodeId::dummy(3)];
        let context = context(&validators);
        let index = |i: usize| context.index_of(&validators[i]).expect("a validator");
        let mut acs = MedianAcs::<Timestamp>::new(&context, WindowId(1));

        acs.propose(DeadlineProposal {
            prev_deadline: Timestamp::from_nanos(5),
            deadline: Timestamp::from_nanos(20),
        });
        assert_eq!(
            acs.poll(),
            Some(AcsOutput::Broadcast(Timestamp::from_nanos(20)))
        );

        acs.handle_message(index(0), Timestamp::from_nanos(10));
        acs.handle_message(index(1), Timestamp::from_nanos(30));
        assert_eq!(acs.decision(), None);
        acs.handle_message(index(2), Timestamp::from_nanos(20));

        assert_eq!(
            acs.decision(),
            Some(&MedianDecision {
                window: WindowId(1),
                prev_first_deadline: Timestamp::from_nanos(5),
                first_deadline: Timestamp::from_nanos(20),
            })
        );
    }
}
