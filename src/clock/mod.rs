use crate::error::{Error, Result};
use crate::servo::{AdjustmentKind, Estimate};
use crate::types::{ClockDomain, LockState, SourceId, Timestamp};

#[derive(Clone, Debug)]
pub struct ClockConfig {
    pub max_slew_ppb: i64,
    pub max_step_ns: i64,
    pub free_run_error_ppb: u64,
}

impl Default for ClockConfig {
    fn default() -> Self { Self { max_slew_ppb: 500_000, max_step_ns: 10_000_000_000, free_run_error_ppb: 100_000 } }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClockEvidence {
    pub raw: Timestamp,
    pub corrected_ns: i64,
    pub error_bound_ns: u64,
    pub estimate_revision: u64,
    pub source: SourceId,
    pub election_epoch: u64,
    pub state: LockState,
}

#[derive(Clone, Copy, Debug)]
struct Anchor {
    raw_ns: i64,
    corrected_ns: i64,
    frequency_ppb: i64,
    estimate: Estimate,
    published_at_ns: i64,
}

pub struct DisciplinedClock {
    config: ClockConfig,
    domain: ClockDomain,
    anchor: Option<Anchor>,
    last_output_ns: i64,
}

impl DisciplinedClock {
    pub fn new(domain: ClockDomain, config: ClockConfig) -> Self {
        Self { config, domain, anchor: None, last_output_ns: i64::MIN }
    }

    pub fn publish(&mut self, estimate: Estimate, raw_now: Timestamp) -> Result<()> {
        if raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        if estimate.offset_ns.unsigned_abs() > self.config.max_step_ns as u64 && estimate.adjustment == AdjustmentKind::Step {
            return Err(Error::InvalidData("step exceeds configured safety limit".into()));
        }
        let previous_now = self.anchor.map(|anchor| corrected_at(anchor, raw_now.nanos));
        let desired = raw_now.nanos.saturating_sub(estimate.offset_ns);
        let corrected = match (previous_now, estimate.adjustment) {
            (None, _) | (_, AdjustmentKind::Step) => desired,
            (Some(current), AdjustmentKind::Slew) => current,
            (Some(current), AdjustmentKind::None) => current,
        };
        let frequency_ppb = estimate.frequency_ppb.clamp(-self.config.max_slew_ppb, self.config.max_slew_ppb);
        self.anchor = Some(Anchor { raw_ns: raw_now.nanos, corrected_ns: corrected, frequency_ppb, estimate, published_at_ns: raw_now.nanos });
        Ok(())
    }

    pub fn read(&mut self, raw_now: Timestamp) -> Result<ClockEvidence> {
        if raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        let anchor = self.anchor.ok_or(Error::NoEstimate)?;
        let calculated = corrected_at(anchor, raw_now.nanos);
        let corrected = calculated.max(self.last_output_ns);
        self.last_output_ns = corrected;
        let elapsed = raw_now.nanos.saturating_sub(anchor.published_at_ns).max(0) as u64;
        let extra_error = if anchor.estimate.state == LockState::Holdover || anchor.estimate.state == LockState::FreeRun {
            ((elapsed as u128 * self.config.free_run_error_ppb as u128) / 1_000_000_000) as u64
        } else { 0 };
        Ok(ClockEvidence {
            raw: raw_now,
            corrected_ns: corrected,
            error_bound_ns: anchor.estimate.error_bound_ns.saturating_add(extra_error),
            estimate_revision: anchor.estimate.revision,
            source: anchor.estimate.source,
            election_epoch: anchor.estimate.election_epoch,
            state: anchor.estimate.state,
        })
    }

    pub fn restore(&mut self, evidence: ClockEvidence, raw_now: Timestamp, estimate: Estimate) -> Result<()> {
        if evidence.raw.domain != self.domain || raw_now.domain != self.domain { return Err(Error::DomainMismatch); }
        if evidence.estimate_revision != estimate.revision { return Err(Error::InvalidData("anchor revision differs from estimate".into())); }
        let elapsed = raw_now.nanos.saturating_sub(evidence.raw.nanos).max(0);
        self.anchor = Some(Anchor {
            raw_ns: raw_now.nanos,
            corrected_ns: evidence.corrected_ns.saturating_add(elapsed),
            frequency_ppb: estimate.frequency_ppb.clamp(-self.config.max_slew_ppb, self.config.max_slew_ppb),
            estimate,
            published_at_ns: raw_now.nanos,
        });
        self.last_output_ns = evidence.corrected_ns;
        Ok(())
    }
}

fn corrected_at(anchor: Anchor, raw_ns: i64) -> i64 {
    let elapsed = raw_ns.saturating_sub(anchor.raw_ns);
    let frequency_delta = ((elapsed as i128 * anchor.frequency_ppb as i128) / 1_000_000_000)
        .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    anchor.corrected_ns.saturating_add(elapsed).saturating_sub(frequency_delta)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn estimate(offset: i64, adjustment: AdjustmentKind) -> Estimate {
        Estimate { revision: 1, source: SourceId::from_u64(1), election_epoch: 1, offset_ns: offset,
            mean_path_delay_ns: 10, frequency_ppb: 0, error_bound_ns: 5,
            state: LockState::Locked, adjustment, sample_time_ns: 0 }
    }

    #[test]
    fn negative_correction_never_makes_reads_go_backwards() {
        let domain = ClockDomain::Simulated;
        let mut clock = DisciplinedClock::new(domain, ClockConfig::default());
        clock.publish(estimate(100, AdjustmentKind::Step), Timestamp::new(domain, 1_000)).unwrap();
        let first = clock.read(Timestamp::new(domain, 2_000)).unwrap();
        clock.publish(estimate(10_000, AdjustmentKind::Slew), Timestamp::new(domain, 2_000)).unwrap();
        let second = clock.read(Timestamp::new(domain, 2_001)).unwrap();
        assert!(second.corrected_ns >= first.corrected_ns);
    }
}
