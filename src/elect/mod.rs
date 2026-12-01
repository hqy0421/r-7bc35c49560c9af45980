use crate::error::{Error, Result};
use crate::types::SourceId;
use crate::wire::ClockQuality;
use std::cmp::Ordering;
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SourceDataset {
    pub identity: SourceId,
    pub quality: ClockQuality,
    pub time_source: u8,
}

impl Ord for SourceDataset {
    fn cmp(&self, other: &Self) -> Ordering {
        (
            self.quality.priority1,
            self.quality.class,
            self.quality.accuracy,
            self.quality.variance,
            self.quality.priority2,
            self.quality.steps_removed,
            self.identity,
        )
            .cmp(&(
                other.quality.priority1,
                other.quality.class,
                other.quality.accuracy,
                other.quality.variance,
                other.quality.priority2,
                other.quality.steps_removed,
                other.identity,
            ))
    }
}

impl PartialOrd for SourceDataset {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceHealth {
    Qualifying,
    Active,
    TimedOut,
    Quarantined,
}

#[derive(Clone, Debug)]
pub struct Candidate {
    pub dataset: SourceDataset,
    pub last_announce_ns: i64,
    pub announce_interval_ns: i64,
    pub consecutive_announces: u16,
    pub health: SourceHealth,
    pub quarantine_until_ns: Option<i64>,
    pub last_sequence: Option<u16>,
    pub restart_generation: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ElectionReason {
    Initial,
    BetterDataset,
    ActiveTimedOut,
    ActiveQuarantined,
    Recovery,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ElectionDecision {
    pub epoch: u64,
    pub previous: Option<SourceId>,
    pub selected: Option<SourceId>,
    pub reason: ElectionReason,
    pub at_ns: i64,
}

#[derive(Clone, Debug)]
pub struct ElectionConfig {
    pub qualify_announces: u16,
    pub timeout_multiplier: u16,
    pub switch_holdoff_ns: i64,
}

impl Default for ElectionConfig {
    fn default() -> Self {
        Self { qualify_announces: 3, timeout_multiplier: 3, switch_holdoff_ns: 500_000_000 }
    }
}

pub struct Elector {
    config: ElectionConfig,
    candidates: BTreeMap<SourceId, Candidate>,
    active: Option<SourceId>,
    epoch: u64,
    active_since_ns: i64,
    decisions: Vec<ElectionDecision>,
}

impl Elector {
    pub fn new(config: ElectionConfig) -> Self {
        Self { config, candidates: BTreeMap::new(), active: None, epoch: 0, active_since_ns: i64::MIN, decisions: Vec::new() }
    }

    pub fn observe_announce(
        &mut self,
        dataset: SourceDataset,
        sequence: u16,
        announce_interval_ns: i64,
        now_ns: i64,
    ) -> Option<ElectionDecision> {
        let candidate = self.candidates.entry(dataset.identity).or_insert(Candidate {
            dataset,
            last_announce_ns: now_ns,
            announce_interval_ns,
            consecutive_announces: 0,
            health: SourceHealth::Qualifying,
            quarantine_until_ns: None,
            last_sequence: None,
            restart_generation: 0,
        });
        if let Some(last) = candidate.last_sequence {
            let forward = sequence.wrapping_sub(last);
            if forward == 0 { return None; }
            if forward > 0x8000 {
                candidate.restart_generation = candidate.restart_generation.saturating_add(1);
                candidate.consecutive_announces = 0;
            }
        }
        candidate.last_sequence = Some(sequence);
        candidate.dataset = dataset;
        candidate.last_announce_ns = now_ns;
        candidate.announce_interval_ns = announce_interval_ns.max(1);
        if candidate.quarantine_until_ns.is_some_and(|until| now_ns < until) {
            candidate.health = SourceHealth::Quarantined;
            return None;
        }
        candidate.quarantine_until_ns = None;
        candidate.consecutive_announces = candidate.consecutive_announces.saturating_add(1);
        if candidate.consecutive_announces >= self.config.qualify_announces {
            candidate.health = if self.active == Some(dataset.identity) { SourceHealth::Active } else { SourceHealth::Qualifying };
        }
        self.recompute(now_ns, ElectionReason::BetterDataset)
    }

    pub fn tick(&mut self, now_ns: i64) -> Option<ElectionDecision> {
        let mut active_timed_out = false;
        for (identity, candidate) in &mut self.candidates {
            if candidate.health == SourceHealth::Quarantined
                && candidate.quarantine_until_ns.is_some_and(|until| now_ns >= until)
            {
                candidate.health = SourceHealth::Qualifying;
                candidate.consecutive_announces = 0;
                candidate.quarantine_until_ns = None;
            }
            let deadline = candidate.last_announce_ns.saturating_add(
                candidate.announce_interval_ns.saturating_mul(self.config.timeout_multiplier as i64),
            );
            if now_ns > deadline && candidate.health != SourceHealth::Quarantined {
                if self.active == Some(*identity) { active_timed_out = true; }
                candidate.health = SourceHealth::TimedOut;
                candidate.consecutive_announces = 0;
            }
        }
        self.recompute(now_ns, if active_timed_out { ElectionReason::ActiveTimedOut } else { ElectionReason::Recovery })
    }

    pub fn quarantine(&mut self, source: SourceId, until_ns: i64, now_ns: i64) -> Option<ElectionDecision> {
        let candidate = self.candidates.get_mut(&source)?;
        candidate.health = SourceHealth::Quarantined;
        candidate.quarantine_until_ns = Some(until_ns);
        candidate.consecutive_announces = 0;
        self.recompute(now_ns, ElectionReason::ActiveQuarantined)
    }

    fn recompute(&mut self, now_ns: i64, reason: ElectionReason) -> Option<ElectionDecision> {
        let best = self.candidates.values()
            .filter(|candidate| {
                matches!(candidate.health, SourceHealth::Qualifying | SourceHealth::Active)
                    && candidate.consecutive_announces >= self.config.qualify_announces
            })
            .min_by_key(|candidate| candidate.dataset)
            .map(|candidate| candidate.dataset.identity);
        if best == self.active { return None; }
        let active_is_usable = self.active.and_then(|id| self.candidates.get(&id))
            .is_some_and(|candidate| candidate.health == SourceHealth::Active);
        if active_is_usable && now_ns.saturating_sub(self.active_since_ns) < self.config.switch_holdoff_ns {
            return None;
        }
        let previous = self.active;
        if let Some(old) = previous.and_then(|id| self.candidates.get_mut(&id)) {
            if old.health == SourceHealth::Active { old.health = SourceHealth::Qualifying; }
        }
        self.active = best;
        if let Some(new) = best.and_then(|id| self.candidates.get_mut(&id)) { new.health = SourceHealth::Active; }
        self.epoch = self.epoch.saturating_add(1);
        self.active_since_ns = now_ns;
        let decision = ElectionDecision {
            epoch: self.epoch,
            previous,
            selected: best,
            reason: if previous.is_none() && best.is_some() { ElectionReason::Initial } else { reason },
            at_ns: now_ns,
        };
        self.decisions.push(decision);
        Some(decision)
    }

    pub fn active(&self) -> Option<SourceId> { self.active }
    pub fn epoch(&self) -> u64 { self.epoch }
    pub fn candidates(&self) -> impl Iterator<Item = &Candidate> { self.candidates.values() }
    pub fn decisions(&self) -> &[ElectionDecision] { &self.decisions }

    pub fn require_active(&self) -> Result<(SourceId, u64)> {
        self.active.map(|source| (source, self.epoch)).ok_or(Error::NoSource)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dataset(id: u64, priority: u8) -> SourceDataset {
        let mut quality = ClockQuality::default();
        quality.priority1 = priority;
        SourceDataset { identity: SourceId::from_u64(id), quality, time_source: 0x20 }
    }

    #[test]
    fn qualifies_then_fails_over_with_new_epoch() {
        let mut elector = Elector::new(ElectionConfig { qualify_announces: 2, timeout_multiplier: 2, switch_holdoff_ns: 0 });
        assert!(elector.observe_announce(dataset(1, 10), 1, 100, 0).is_none());
        assert_eq!(elector.observe_announce(dataset(1, 10), 2, 100, 10).unwrap().selected, Some(SourceId::from_u64(1)));
        elector.observe_announce(dataset(2, 20), 1, 100, 20);
        elector.observe_announce(dataset(2, 20), 2, 100, 30);
        let decision = elector.tick(225).unwrap();
        assert_eq!(decision.selected, Some(SourceId::from_u64(2)));
        assert_eq!(decision.epoch, 2);
    }

    #[test]
    fn quarantine_forces_a_decision() {
        let mut elector = Elector::new(ElectionConfig { qualify_announces: 1, timeout_multiplier: 3, switch_holdoff_ns: 0 });
        elector.observe_announce(dataset(1, 10), 1, 100, 0);
        elector.observe_announce(dataset(2, 20), 1, 100, 1);
        let decision = elector.quarantine(SourceId::from_u64(1), 500, 2).unwrap();
        assert_eq!(decision.selected, Some(SourceId::from_u64(2)));
    }
}
