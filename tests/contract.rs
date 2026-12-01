use phasecompass::clock::{ClockConfig, DisciplinedClock};
use phasecompass::correlate::TimestampSample;
use phasecompass::servo::{AdjustmentKind, Estimate};
use phasecompass::trace::{migrate_v1_to_v2, replay_wire_bytes, TraceEvent, TraceReader, TraceVersion, TraceWriter};
use phasecompass::wire::{decode_stream, encode, encode_extension, Frame, Header, Message};
use phasecompass::{ClockDomain, ExchangeKey, LockState, SourceId, Timestamp};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("phasecompass-contract-{name}-{}-{}", std::process::id(), SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()))
}

#[test]
fn v1_to_v2_keeps_all_timestamp_values() {
    let input = temp("v1");
    let output = temp("v2");
    let sample = TimestampSample {
        key: ExchangeKey { source: SourceId::ZERO, domain: 0, sequence: 65535, epoch: 0 },
        timestamp_domain: ClockDomain::Simulated,
        t1_master_send: -100, t2_local_receive: 25, t3_local_send: 400, t4_master_receive: 505,
        sync_correction_ns: 4, delay_correction_ns: 7, offset_ns: 8, mean_path_delay_ns: 9, completed_at_ns: 600,
    };
    let mut writer = TraceWriter::create(&input, TraceVersion::V1).unwrap();
    writer.append(&TraceEvent::Sample(sample)).unwrap();
    writer.flush_durable().unwrap();
    migrate_v1_to_v2(&input, &output, SourceId::from_u64(44), 12).unwrap();
    let records = TraceReader::open(&output).unwrap().read_all().unwrap();
    let TraceEvent::Sample(actual) = records[0].event else { panic!() };
    assert_eq!((actual.t1_master_send, actual.t2_local_receive, actual.t3_local_send, actual.t4_master_receive), (-100, 25, 400, 505));
    assert_eq!(actual.key.source, SourceId::from_u64(44));
    assert_eq!(actual.key.epoch, 12);
    let _ = std::fs::remove_file(input); let _ = std::fs::remove_file(output);
}

#[test]
fn clock_evidence_is_bound_to_published_revision() {
    let domain = ClockDomain::Simulated;
    let mut clock = DisciplinedClock::new(domain, ClockConfig::default());
    let estimate = Estimate { revision: 17, source: SourceId::from_u64(3), election_epoch: 4, offset_ns: 200,
        mean_path_delay_ns: 100, frequency_ppb: 10, error_bound_ns: 50, state: LockState::Locked,
        adjustment: AdjustmentKind::Step, sample_time_ns: 1_000 };
    clock.publish(estimate, Timestamp::new(domain, 1_000)).unwrap();
    let evidence = clock.read(Timestamp::new(domain, 2_000)).unwrap();
    assert_eq!(evidence.estimate_revision, 17);
    assert_eq!(evidence.source, SourceId::from_u64(3));
    assert_eq!(evidence.election_epoch, 4);
}

#[test]
fn extension_frames_survive_capture_and_replay_verbatim() {
    let path = temp("wire");
    let header = Header { domain: 7, sequence: 1, source: SourceId::from_u64(9), flags: 1, correction_nanos: 0 };
    let sync = encode(&Message::Sync { header, origin: None });
    let extension = encode_extension(0xa3, &header, &[0xde, 0xad]).unwrap();
    let follow_up = encode(&Message::FollowUp {
        header: Header { sequence: 2, ..header },
        precise_origin: Timestamp::new(ClockDomain::Simulated, 55),
    });
    let mut stream = Vec::new();
    stream.extend_from_slice(&sync);
    stream.extend_from_slice(&extension);
    stream.extend_from_slice(&follow_up);
    // Partial trailing extension frame: only the last valid boundary is captured.
    let partial = encode_extension(0xa4, &header, &[1, 2, 3]).unwrap();
    stream.extend_from_slice(&partial[..5]);

    let mut writer = TraceWriter::create(&path, TraceVersion::V2).unwrap();
    let report = writer.append_wire_stream(&stream).unwrap();
    writer.flush_durable().unwrap();
    assert_eq!((report.captured, report.known_frames, report.extension_frames), (3, 2, 1));
    assert!(report.truncated);

    let records = TraceReader::open(&path).unwrap().read_all().unwrap();
    assert_eq!(records.len(), 3);
    let TraceEvent::WireFrame(retained) = &records[1].event else { panic!("extension must be a retained raw frame") };
    assert_eq!(retained.bytes, extension);
    retained.verify_crc().unwrap();

    // Replay reconstructs the exact complete-frame bytes, then re-walks them.
    let rebuilt = replay_wire_bytes(&records);
    let expected: Vec<u8> = sync.iter().chain(extension.iter()).chain(follow_up.iter()).copied().collect();
    assert_eq!(rebuilt, expected);
    let reparsed = decode_stream(&rebuilt).unwrap();
    assert!(!reparsed.truncated);
    assert_eq!(reparsed.frames.len(), 3);
    assert!(matches!(reparsed.frames[0], Frame::Known(Message::Sync { .. })));
    assert!(matches!(reparsed.frames[1], Frame::Ignored(_)));
    assert!(matches!(reparsed.frames[2], Frame::Known(Message::FollowUp { .. })));
    let _ = std::fs::remove_file(path);
}
