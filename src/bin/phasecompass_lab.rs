use phasecompass::lab::{run_scenario, write_v1_sample};
use phasecompass::trace::{inspect, migrate_v1_to_v2, replay_wire_bytes, TraceReader, TraceVersion, TraceWriter};
use phasecompass::wire::decode_stream;
use phasecompass::SourceId;
use std::path::PathBuf;

fn usage() {
    eprintln!("usage:\n  phasecompass-lab <baseline|delay-step|source-failover|sequence-wrap> [--trace FILE]\n  phasecompass-lab make-v1 FILE\n  phasecompass-lab inspect FILE\n  phasecompass-lab replay FILE\n  phasecompass-lab capture-wire WIRE_INPUT PCCAP_OUTPUT\n  phasecompass-lab replay-wire PCCAP_INPUT\n  phasecompass-lab migrate-v1 INPUT OUTPUT SOURCE_HEX EPOCH");
}

fn main() {
    if let Err(error) = run() { eprintln!("phasecompass-lab: {error}"); std::process::exit(1); }
}

fn run() -> phasecompass::Result<()> {
    let mut args = std::env::args().skip(1);
    let Some(command) = args.next() else { usage(); std::process::exit(2) };
    match command.as_str() {
        "baseline" | "delay-step" | "source-failover" | "sequence-wrap" => {
            let mut trace = None;
            while let Some(arg) = args.next() {
                if arg == "--trace" { trace = args.next().map(PathBuf::from); } else { usage(); std::process::exit(2); }
            }
            let report = run_scenario(&command, trace.as_deref())?;
            print!("{}", report.render());
        }
        "make-v1" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            println!("wrote {} v1 records to {}", write_v1_sample(&path)?, path.display());
        }
        "inspect" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let report = inspect(&path)?;
            println!("valid_records={} valid_bytes={} truncated_at={:?} checksum_error_at={:?}", report.valid_records, report.valid_bytes, report.truncated_at, report.checksum_error_at);
        }
        "replay" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let reader = TraceReader::open(&path)?;
            let version = reader.version();
            let records = reader.read_all()?;
            println!("version={version:?} records={}", records.len());
            for record in records { println!("offset={} event={:?}", record.offset, record.event); }
        }
        "capture-wire" => {
            let input = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let output = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let stream = std::fs::read(&input)?;
            let mut writer = TraceWriter::create(&output, TraceVersion::V2)?;
            let report = writer.append_wire_stream(&stream)?;
            writer.flush_durable()?;
            println!(
                "captured={} known={} extensions={} valid_bytes={} truncated={} -> {}",
                report.captured, report.known_frames, report.extension_frames, report.valid_bytes, report.truncated, output.display()
            );
        }
        "replay-wire" => {
            let path = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let records = TraceReader::open(&path)?.read_all()?;
            let bytes = replay_wire_bytes(&records);
            let parsed = decode_stream(&bytes)?;
            println!(
                "wire_records={} known={} extensions={} truncated={}",
                parsed.frames.len(), parsed.known_messages().count(),
                parsed.frames.iter().filter(|frame| frame.raw().is_some()).count(),
                parsed.truncated
            );
            for frame in &parsed.frames {
                match frame {
                    phasecompass::wire::Frame::Known(message) => println!("kind={} message={message:?}", frame.kind()),
                    phasecompass::wire::Frame::Ignored(raw) => {
                        println!("kind=0x{:02x} ignored bytes={} crc={:08x}", raw.kind(), raw.bytes.len(), raw.stored_crc())
                    }
                }
            }
        }
        "migrate-v1" => {
            let input = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let output = PathBuf::from(args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }));
            let source_text = args.next().unwrap_or_else(|| { usage(); std::process::exit(2) });
            let source = u64::from_str_radix(source_text.trim_start_matches("0x"), 16)
                .map_err(|_| phasecompass::Error::InvalidData("invalid source hex".into()))?;
            let epoch: u64 = args.next().unwrap_or_else(|| { usage(); std::process::exit(2) }).parse()
                .map_err(|_| phasecompass::Error::InvalidData("invalid epoch".into()))?;
            println!("migrated {} records", migrate_v1_to_v2(input, output, SourceId::from_u64(source), epoch)?);
        }
        _ => { usage(); std::process::exit(2); }
    }
    Ok(())
}
