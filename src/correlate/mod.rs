use crate::error::{Error, Result};
use crate::types::{ClockDomain, ExchangeKey, SampleDisposition, SourceId, Timestamp};
use crate::wire::Message;
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CorrelatorConfig {
    pub max_inflight: usize,
    pub exchange_timeout_ns: i64,
    pub max_abs_correction_ns: i64,
}

impl Default for CorrelatorConfig {
    fn default() -> Self {
        Self { max_inflight: 1024, exchange_timeout_ns: 2_000_000_000, max_abs_correction_ns: 1_000_000_000 }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimestampSample {
    pub key: ExchangeKey,
    pub timestamp_domain: ClockDomain,
    pub t1_master_send: i64,
    pub t2_local_receive: i64,
    pub t3_local_send: i64,
    pub t4_master_receive: i64,
    pub sync_correction_ns: i64,
    pub delay_correction_ns: i64,
    pub offset_ns: i64,
    pub mean_path_delay_ns: i64,
    pub completed_at_ns: i64,
}

impl TimestampSample {
    pub fn calculate(
        key: ExchangeKey,
        t1: Timestamp,
        t2: Timestamp,
        t3: Timestamp,
        t4: Timestamp,
        sync_correction_ns: i64,
        delay_correction_ns: i64,
        completed_at_ns: i64,
    ) -> Result<Self> {
        if !(t1.domain == t2.domain && t2.domain == t3.domain && t3.domain == t4.domain) {
            return Err(Error::DomainMismatch);
        }
        let forward = t2.nanos.saturating_sub(t1.nanos).saturating_sub(sync_correction_ns);
        let reverse = t4.nanos.saturating_sub(t3.nanos).saturating_sub(delay_correction_ns);
        let offset = forward.saturating_sub(reverse) / 2;
        let delay = forward.saturating_add(reverse) / 2;
        Ok(Self {
            key,
            timestamp_domain: t1.domain,
            t1_master_send: t1.nanos,
            t2_local_receive: t2.nanos,
            t3_local_send: t3.nanos,
            t4_master_receive: t4.nanos,
            sync_correction_ns,
            delay_correction_ns,
            offset_ns: offset,
            mean_path_delay_ns: delay,
            completed_at_ns,
        })
    }
}

#[derive(Clone, Debug)]
struct PartialExchange {
    key: ExchangeKey,
    t1: Option<Timestamp>,
    t2: Option<Timestamp>,
    t3: Option<Timestamp>,
    t4: Option<Timestamp>,
    sync_correction_ns: i64,
    delay_correction_ns: i64,
    first_seen_ns: i64,
    last_seen_ns: i64,
}

impl PartialExchange {
    fn new(key: ExchangeKey, now_ns: i64) -> Self {
        Self {
            key,
            t1: None,
            t2: None,
            t3: None,
            t4: None,
            sync_correction_ns: 0,
            delay_correction_ns: 0,
            first_seen_ns: now_ns,
            last_seen_ns: now_ns,
        }
    }

    fn complete(&self) -> bool { self.t1.is_some() && self.t2.is_some() && self.t3.is_some() && self.t4.is_some() }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OrphanReport {
    pub key: ExchangeKey,
    pub missing_t1: bool,
    pub missing_t2: bool,
    pub missing_t3: bool,
    pub missing_t4: bool,
    pub age_ns: i64,
}

#[derive(Clone, Debug)]
pub struct IngestResult {
    pub sample: Option<TimestampSample>,
    pub disposition: SampleDisposition,
}

pub struct Correlator {
    config: CorrelatorConfig,
    active_source: Option<SourceId>,
    active_epoch: u64,
    exchanges: HashMap<ExchangeKey, PartialExchange>,
    insertion_order: VecDeque<ExchangeKey>,
    published: HashSet<ExchangeKey>,
    orphaned: Vec<OrphanReport>,
}

impl Correlator {
    pub fn new(config: CorrelatorConfig) -> Self {
        Self {
            config,
            active_source: None,
            active_epoch: 0,
            exchanges: HashMap::new(),
            insertion_order: VecDeque::new(),
            published: HashSet::new(),
            orphaned: Vec::new(),
        }
    }

    pub fn set_active_source(&mut self, source: Option<SourceId>, epoch: u64, now_ns: i64) {
        if epoch == self.active_epoch && source == self.active_source { return; }
        self.expire_all(now_ns);
        self.active_source = source;
        self.active_epoch = epoch;
    }

    pub fn ingest(&mut self, message: &Message, local_timestamp: Timestamp, now_ns: i64) -> Result<IngestResult> {
        self.expire(now_ns);
        let header = message.header();
        let key = ExchangeKey { source: header.source, domain: header.domain, sequence: header.sequence, epoch: self.active_epoch };
        if self.published.contains(&key) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Duplicate });
        }
        if self.active_source != Some(header.source) {
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch });
        }
        if header.correction_nanos.unsigned_abs() > self.config.max_abs_correction_ns as u64 {
            return Err(Error::InvalidData("correction exceeds configured bound".into()));
        }
        let is_new = !self.exchanges.contains_key(&key);
        if is_new {
            self.exchanges.insert(key, PartialExchange::new(key, now_ns));
            self.insertion_order.push_back(key);
        }
        let partial = self.exchanges.get_mut(&key).expect("inserted exchange");
        partial.last_seen_ns = now_ns;
        match message {
            Message::Sync { origin, .. } => {
                partial.t2 = Some(local_timestamp);
                partial.sync_correction_ns = header.correction_nanos;
                if let Some(origin) = origin { partial.t1 = Some(*origin); }
            }
            Message::FollowUp { precise_origin, .. } => {
                partial.t1 = Some(*precise_origin);
                partial.sync_correction_ns = partial.sync_correction_ns.saturating_add(header.correction_nanos);
            }
            Message::DelayReq { sent_at, .. } => partial.t3 = Some(*sent_at),
            Message::DelayResp { request_received_at, .. } => {
                partial.t4 = Some(*request_received_at);
                partial.delay_correction_ns = header.correction_nanos;
            }
            _ => return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted }),
        }
        if !partial.complete() {
            self.enforce_capacity(now_ns);
            return Ok(IngestResult { sample: None, disposition: SampleDisposition::Accepted });
        }
        let partial = self.exchanges.remove(&key).unwrap();
        self.insertion_order.retain(|candidate| *candidate != key);
        let sample = TimestampSample::calculate(
            partial.key,
            partial.t1.unwrap(), partial.t2.unwrap(), partial.t3.unwrap(), partial.t4.unwrap(),
            partial.sync_correction_ns, partial.delay_correction_ns, now_ns,
        )?;
        self.published.insert(key);
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        Ok(IngestResult { sample: Some(sample), disposition })
    }

    pub fn ingest_sample(&mut self, sample: TimestampSample) -> IngestResult {
        if sample.key.epoch != self.active_epoch || self.active_source != Some(sample.key.source) {
            return IngestResult { sample: None, disposition: SampleDisposition::StaleEpoch };
        }
        if !self.published.insert(sample.key) {
            return IngestResult { sample: None, disposition: SampleDisposition::Duplicate };
        }
        let disposition = if sample.mean_path_delay_ns < 0 { SampleDisposition::NegativeDelay } else { SampleDisposition::Accepted };
        IngestResult { sample: Some(sample), disposition }
    }

    fn enforce_capacity(&mut self, now_ns: i64) {
        while self.exchanges.len() > self.config.max_inflight {
            let Some(oldest) = self.insertion_order.pop_front() else { break; };
            if let Some(partial) = self.exchanges.remove(&oldest) { self.record_orphan(&partial, now_ns); }
        }
    }

    pub fn expire(&mut self, now_ns: i64) {
        let expired: Vec<_> = self.exchanges.iter()
            .filter(|(_, partial)| now_ns.saturating_sub(partial.first_seen_ns) > self.config.exchange_timeout_ns)
            .map(|(key, _)| *key).collect();
        for key in expired {
            if let Some(partial) = self.exchanges.remove(&key) { self.record_orphan(&partial, now_ns); }
            self.insertion_order.retain(|candidate| *candidate != key);
        }
    }

    fn expire_all(&mut self, now_ns: i64) {
        let exchanges = std::mem::take(&mut self.exchanges);
        for partial in exchanges.values() { self.record_orphan(partial, now_ns); }
        self.insertion_order.clear();
    }

    fn record_orphan(&mut self, partial: &PartialExchange, now_ns: i64) {
        self.orphaned.push(OrphanReport {
            key: partial.key,
            missing_t1: partial.t1.is_none(), missing_t2: partial.t2.is_none(),
            missing_t3: partial.t3.is_none(), missing_t4: partial.t4.is_none(),
            age_ns: now_ns.saturating_sub(partial.first_seen_ns),
        });
    }

    pub fn orphans(&self) -> &[OrphanReport] { &self.orphaned }
    pub fn inflight(&self) -> usize { self.exchanges.len() }
    pub fn active_epoch(&self) -> u64 { self.active_epoch }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Header;

    fn header(sequence: u16) -> Header {
        Header { domain: 1, sequence, source: SourceId::from_u64(1), flags: Header::TWO_STEP, correction_nanos: 0 }
    }

    #[test]
    fn out_of_order_two_step_exchange_completes() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        let d = ClockDomain::Simulated;
        let messages = [
            Message::FollowUp { header: header(7), precise_origin: Timestamp::new(d, 1_000) },
            Message::Sync { header: header(7), origin: None },
            Message::DelayReq { header: header(7), sent_at: Timestamp::new(d, 2_100) },
            Message::DelayResp { header: header(7), request_received_at: Timestamp::new(d, 2_180), requester: SourceId::from_u64(9) },
        ];
        c.ingest(&messages[0], Timestamp::new(d, 0), 1).unwrap();
        c.ingest(&messages[1], Timestamp::new(d, 1_120), 2).unwrap();
        c.ingest(&messages[2], Timestamp::new(d, 2_100), 3).unwrap();
        let result = c.ingest(&messages[3], Timestamp::new(d, 0), 4).unwrap();
        let sample = result.sample.unwrap();
        assert_eq!(sample.mean_path_delay_ns, 100);
        assert_eq!(sample.offset_ns, 20);
    }

    #[test]
    fn switching_epoch_orphans_old_exchange() {
        let mut c = Correlator::new(CorrelatorConfig::default());
        c.set_active_source(Some(SourceId::from_u64(1)), 1, 0);
        c.ingest(&Message::Sync { header: header(2), origin: None }, Timestamp::new(ClockDomain::Simulated, 10), 1).unwrap();
        c.set_active_source(Some(SourceId::from_u64(2)), 2, 2);
        assert_eq!(c.inflight(), 0);
        assert_eq!(c.orphans().len(), 1);
    }
}
