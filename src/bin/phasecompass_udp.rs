use phasecompass::wire::{ClockQuality, Header, Message, UdpEndpoint};
use phasecompass::{ClockDomain, Error, Result, SourceId, Timestamp};
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn main() {
    if let Err(error) = run() { eprintln!("phasecompass-udp: {error}"); std::process::exit(1); }
}

fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("master") => master(parse_addr(args.next())?),
        Some("probe") => probe(parse_addr(args.next())?),
        _ => Err(Error::InvalidData("usage: phasecompass-udp <master|probe> ADDRESS".into())),
    }
}

fn parse_addr(value: Option<String>) -> Result<SocketAddr> {
    value.ok_or_else(|| Error::InvalidData("missing address".into()))?.parse()
        .map_err(|_| Error::InvalidData("invalid socket address".into()))
}

fn now_ns() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos().min(i64::MAX as u128) as i64
}

fn master(address: SocketAddr) -> Result<()> {
    let endpoint = UdpEndpoint::bind(address, Duration::from_secs(10))?;
    println!("listening={}", endpoint.local_addr()?);
    let (request, peer) = endpoint.recv()?;
    let sequence = request.header().sequence;
    let requester = request.header().source;
    let source = SourceId::from_u64(0x7068_6173_6563_6f6d);
    let header = Header { domain: 7, sequence, source, flags: Header::UNICAST, correction_nanos: 0 };
    let reply = match &request {
        Message::Announce { .. } => Message::Announce { header, quality: ClockQuality::default(), announce_interval_ms: 250 },
        Message::DelayReq { .. } => Message::DelayResp { header, request_received_at: Timestamp::new(ClockDomain::Realtime, now_ns()), requester },
        _ => return Err(Error::InvalidData("master expected Announce or DelayReq".into())),
    };
    endpoint.send_to(&reply, peer)?;
    println!("peer={peer} request={:?} reply={:?}", request, reply);
    Ok(())
}

fn probe(master: SocketAddr) -> Result<()> {
    let endpoint = UdpEndpoint::bind("127.0.0.1:0".parse().unwrap(), Duration::from_secs(3))?;
    let source = SourceId::from_u64(0x7072_6f62_652d_3031);
    let header = Header { domain: 7, sequence: 1, source, flags: Header::UNICAST, correction_nanos: 0 };
    let request = Message::DelayReq { header, sent_at: Timestamp::new(ClockDomain::Realtime, now_ns()) };
    endpoint.send_to(&request, master)?;
    let (reply, peer) = endpoint.recv()?;
    println!("local={} peer={peer} request={:?} reply={:?}", endpoint.local_addr()?, request, reply);
    Ok(())
}
