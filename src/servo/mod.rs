use crate::correlate::TimestampSample;
use crate::types::{LockState, SampleDisposition, SourceId};
use std::collections::VecDeque;

#[derive(Clone, Debug)]
pub struct ServoConfig {
    pub window: usize,
    pub minimum_lock_samples: usize,
    pub delay_outlier_floor_ns: i64,
    pub delay_mad_multiplier: i64,
    pub step_threshold_ns: i64,
    pub max_frequency_ppb: i64,
    pub holdover_base_error_ns: u64,
    pub holdover_drift_ppb: u64,
}

impl Default for ServoConfig {
    fn default() -> Self {
        Self {
            window: 32,
            minimum_lock_samples: 6,
            delay_outlier_floor_ns: 50_000,
            delay_mad_multiplier: 6,
            step_threshold_ns: 50_000_000,
            max_frequency_ppb: 200_000,
            holdover_base_error_ns: 100_000,
            holdover_drift_ppb: 50_000,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdjustmentKind { None, Step, Slew }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Estimate {
    pub revision: u64,
    pub source: SourceId,
    pub election_epoch: u64,
    pub offset_ns: i64,
    pub mean_path_delay_ns: i64,
    pub frequency_ppb: i64,
    pub error_bound_ns: u64,
    pub state: LockState,
    pub adjustment: AdjustmentKind,
    pub sample_time_ns: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ServoDecision {
    pub disposition: SampleDisposition,
    pub estimate: Option<Estimate>,
    pub delay_median_ns: i64,
    pub delay_mad_ns: i64,
}

pub struct Servo {
    config: ServoConfig,
    source: Option<SourceId>,
    epoch: u64,
    state: LockState,
    samples: VecDeque<TimestampSample>,
    revision: u64,
    latest: Option<Estimate>,
    last_good_time_ns: Option<i64>,
    rejected: u64,
}

impl Servo {
    pub fn new(config: ServoConfig) -> Self {
        Self {
            config, source: None, epoch: 0, state: LockState::FreeRun, samples: VecDeque::new(),
            revision: 0, latest: None, last_good_time_ns: None, rejected: 0,
        }
    }

    pub fn select_source(&mut self, source: Option<SourceId>, epoch: u64, now_ns: i64) -> Option<Estimate> {
        if self.source == source && self.epoch == epoch { return self.latest; }
        self.source = source;
        self.epoch = epoch;
        self.samples.clear();
        self.state = if source.is_some() { LockState::Acquiring } else if self.latest.is_some() { LockState::Holdover } else { LockState::FreeRun };
        if source.is_some() {
            self.last_good_time_ns = None;
        }
        if self.state == LockState::Holdover {
            self.revision = self.revision.saturating_add(1);
            let previous = self.latest.unwrap();
            self.latest = Some(Estimate {
                revision: self.revision,
                state: LockState::Holdover,
                adjustment: AdjustmentKind::None,
                sample_time_ns: now_ns,
                error_bound_ns: previous.error_bound_ns.max(self.config.holdover_base_error_ns),
                ..previous
            });
        }
        self.latest
    }

    pub fn ingest(&mut self, sample: TimestampSample) -> ServoDecision {
        if self.source != Some(sample.key.source) || self.epoch != sample.key.epoch {
            self.rejected = self.rejected.saturating_add(1);
            return ServoDecision { disposition: SampleDisposition::StaleEpoch, estimate: None, delay_median_ns: 0, delay_mad_ns: 0 };
        }
        if sample.mean_path_delay_ns < 0 {
            self.rejected = self.rejected.saturating_add(1);
            return ServoDecision { disposition: SampleDisposition::NegativeDelay, estimate: None, delay_median_ns: 0, delay_mad_ns: 0 };
        }
        let mut delays: Vec<i64> = self.samples.iter().map(|entry| entry.mean_path_delay_ns).collect();
        delays.push(sample.mean_path_delay_ns);
        let delay_median = median(&mut delays);
        let mut deviations: Vec<i64> = delays.iter().map(|delay| delay.saturating_sub(delay_median).abs()).collect();
        let mad = median(&mut deviations);
        let limit = self.config.delay_outlier_floor_ns.max(mad.saturating_mul(self.config.delay_mad_multiplier));
        if self.samples.len() >= 4 && sample.mean_path_delay_ns.saturating_sub(delay_median).abs() > limit {
            self.rejected = self.rejected.saturating_add(1);
            return ServoDecision { disposition: SampleDisposition::DelayOutlier, estimate: None, delay_median_ns: delay_median, delay_mad_ns: mad };
        }
        self.samples.push_back(sample);
        while self.samples.len() > self.config.window.max(2) { self.samples.pop_front(); }
        let estimate = self.recompute();
        ServoDecision { disposition: SampleDisposition::Accepted, estimate: Some(estimate), delay_median_ns: delay_median, delay_mad_ns: mad }
    }

    fn recompute(&mut self) -> Estimate {
        let latest_sample = *self.samples.back().unwrap();
        let mut offsets: Vec<i64> = self.samples.iter().map(|sample| sample.offset_ns).collect();
        let mut delays: Vec<i64> = self.samples.iter().map(|sample| sample.mean_path_delay_ns).collect();
        let offset = median(&mut offsets);
        let delay = median(&mut delays);
        let frequency = regression_ppb(&self.samples).clamp(-self.config.max_frequency_ppb, self.config.max_frequency_ppb);
        self.state = if self.samples.len() >= self.config.minimum_lock_samples { LockState::Locked } else { LockState::Acquiring };
        let adjustment = if self.latest.is_none() || (self.state == LockState::Acquiring && offset.unsigned_abs() > self.config.step_threshold_ns as u64) {
            AdjustmentKind::Step
        } else {
            AdjustmentKind::Slew
        };
        let spread = offsets.iter().map(|value| value.saturating_sub(offset).abs() as u64).max().unwrap_or(0);
        let error_bound = spread.saturating_add(delay.max(0) as u64).saturating_add(1);
        self.revision = self.revision.saturating_add(1);
        let estimate = Estimate {
            revision: self.revision,
            source: latest_sample.key.source,
            election_epoch: latest_sample.key.epoch,
            offset_ns: offset,
            mean_path_delay_ns: delay,
            frequency_ppb: frequency,
            error_bound_ns: error_bound,
            state: self.state,
            adjustment,
            sample_time_ns: latest_sample.completed_at_ns,
        };
        self.last_good_time_ns = Some(latest_sample.completed_at_ns);
        self.latest = Some(estimate);
        estimate
    }

    pub fn tick(&mut self, now_ns: i64, source_timeout_ns: i64) -> Option<Estimate> {
        let latest = self.latest?;
        let last_good = self.last_good_time_ns?;
        if now_ns.saturating_sub(last_good) <= source_timeout_ns { return Some(latest); }
        let elapsed = now_ns.saturating_sub(last_good).max(0) as u64;
        let drift = ((elapsed as u128 * self.config.holdover_drift_ppb as u128) / 1_000_000_000) as u64;
        self.state = LockState::Holdover;
        self.revision = self.revision.saturating_add(1);
        let estimate = Estimate {
            revision: self.revision,
            state: LockState::Holdover,
            adjustment: AdjustmentKind::None,
            sample_time_ns: now_ns,
            error_bound_ns: latest.error_bound_ns.max(self.config.holdover_base_error_ns).saturating_add(drift),
            ..latest
        };
        self.latest = Some(estimate);
        Some(estimate)
    }

    pub fn latest(&self) -> Option<Estimate> { self.latest }
    pub fn state(&self) -> LockState { self.state }
    pub fn rejected_samples(&self) -> u64 { self.rejected }
    pub fn sample_count(&self) -> usize { self.samples.len() }
}

fn median(values: &mut [i64]) -> i64 {
    if values.is_empty() { return 0; }
    values.sort_unstable();
    let middle = values.len() / 2;
    if values.len() % 2 == 0 { values[middle - 1].saturating_add(values[middle]) / 2 } else { values[middle] }
}

fn regression_ppb(samples: &VecDeque<TimestampSample>) -> i64 {
    if samples.len() < 2 { return 0; }
    let first = samples.front().unwrap();
    let base_time = first.completed_at_ns as i128;
    let n = samples.len() as i128;
    let mut sum_x = 0i128;
    let mut sum_y = 0i128;
    let mut sum_xx = 0i128;
    let mut sum_xy = 0i128;
    for sample in samples {
        let x = sample.completed_at_ns as i128 - base_time;
        let y = sample.offset_ns as i128;
        sum_x += x;
        sum_y += y;
        sum_xx += x.saturating_mul(x);
        sum_xy += x.saturating_mul(y);
    }
    let numerator = n.saturating_mul(sum_xy).saturating_sub(sum_x.saturating_mul(sum_y));
    let denominator = n.saturating_mul(sum_xx).saturating_sub(sum_x.saturating_mul(sum_x));
    if denominator == 0 { 0 } else { (numerator.saturating_mul(1_000_000_000) / denominator).clamp(i64::MIN as i128, i64::MAX as i128) as i64 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ClockDomain, ExchangeKey};

    fn sample(sequence: u16, offset: i64, delay: i64, time: i64) -> TimestampSample {
        TimestampSample {
            key: ExchangeKey { source: SourceId::from_u64(1), domain: 1, sequence, epoch: 1 },
            timestamp_domain: ClockDomain::Simulated,
            t1_master_send: 0, t2_local_receive: 0, t3_local_send: 0, t4_master_receive: 0,
            sync_correction_ns: 0, delay_correction_ns: 0,
            offset_ns: offset, mean_path_delay_ns: delay, completed_at_ns: time,
        }
    }

    #[test]
    fn locks_and_rejects_delay_spike() {
        let mut servo = Servo::new(ServoConfig { minimum_lock_samples: 4, delay_outlier_floor_ns: 20, ..ServoConfig::default() });
        servo.select_source(Some(SourceId::from_u64(1)), 1, 0);
        for i in 0..4 { servo.ingest(sample(i, 10 + i as i64, 100 + i as i64, i as i64 * 1_000_000_000)); }
        assert_eq!(servo.state(), LockState::Locked);
        let decision = servo.ingest(sample(9, 12, 10_000, 5_000_000_000));
        assert_eq!(decision.disposition, SampleDisposition::DelayOutlier);
    }

    #[test]
    fn holdover_uncertainty_only_grows() {
        let mut servo = Servo::new(ServoConfig::default());
        servo.select_source(Some(SourceId::from_u64(1)), 1, 0);
        servo.ingest(sample(1, 10, 100, 0));
        let a = servo.tick(2_000_000_000, 1_000_000_000).unwrap();
        let b = servo.tick(4_000_000_000, 1_000_000_000).unwrap();
        assert!(b.error_bound_ns >= a.error_bound_ns);
    }
}
