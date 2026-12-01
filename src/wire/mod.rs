use crate::error::{Error, Result};
use crate::types::{ClockDomain, SourceId, Timestamp};
use std::net::{SocketAddr, UdpSocket};
use std::time::Duration;

pub const MAGIC: [u8; 4] = *b"PCP2";
pub const HEADER_LEN: usize = 32;
pub const MAX_FRAME: usize = 512;

/// Kinds 1..=6 are the v2 messages understood by every implementation.
pub const KNOWN_KIND_MIN: u8 = 1;
pub const KNOWN_KIND_MAX: u8 = 6;
/// Extension frames set the high bit: an implementation that does not know the
/// kind may skip the frame using its length field and keep parsing the stream.
/// Unknown kinds without this bit are critical and fail the whole segment.
pub const IGNORABLE_KIND_BASE: u8 = 0x80;

pub const fn is_known_kind(kind: u8) -> bool {
    kind >= KNOWN_KIND_MIN && kind <= KNOWN_KIND_MAX
}

pub const fn is_ignorable_kind(kind: u8) -> bool {
    kind >= IGNORABLE_KIND_BASE
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Header {
    pub domain: u8,
    pub sequence: u16,
    pub source: SourceId,
    pub flags: u8,
    pub correction_nanos: i64,
}

impl Header {
    pub const TWO_STEP: u8 = 0x01;
    pub const UNICAST: u8 = 0x02;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClockQuality {
    pub priority1: u8,
    pub class: u8,
    pub accuracy: u8,
    pub variance: u16,
    pub priority2: u8,
    pub steps_removed: u16,
}

impl Default for ClockQuality {
    fn default() -> Self {
        Self { priority1: 128, class: 248, accuracy: 0xfe, variance: 0xffff, priority2: 128, steps_removed: 0 }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Message {
    Announce { header: Header, quality: ClockQuality, announce_interval_ms: u32 },
    Sync { header: Header, origin: Option<Timestamp> },
    FollowUp { header: Header, precise_origin: Timestamp },
    DelayReq { header: Header, sent_at: Timestamp },
    DelayResp { header: Header, request_received_at: Timestamp, requester: SourceId },
    SourceState { header: Header, healthy: bool, reason_code: u16 },
}

impl Message {
    pub fn header(&self) -> &Header {
        match self {
            Self::Announce { header, .. }
            | Self::Sync { header, .. }
            | Self::FollowUp { header, .. }
            | Self::DelayReq { header, .. }
            | Self::DelayResp { header, .. }
            | Self::SourceState { header, .. } => header,
        }
    }

    pub const fn kind(&self) -> u8 {
        match self {
            Self::Announce { .. } => 1,
            Self::Sync { .. } => 2,
            Self::FollowUp { .. } => 3,
            Self::DelayReq { .. } => 4,
            Self::DelayResp { .. } => 5,
            Self::SourceState { .. } => 6,
        }
    }
}

pub fn encode(message: &Message) -> Vec<u8> {
    let header = message.header();
    let mut out = Vec::with_capacity(96);
    out.extend_from_slice(&MAGIC);
    out.push(message.kind());
    out.push(header.domain);
    out.extend_from_slice(&header.sequence.to_be_bytes());
    out.extend_from_slice(&header.source.0);
    out.push(header.flags);
    out.extend_from_slice(&[0; 3]);
    out.extend_from_slice(&header.correction_nanos.to_be_bytes());
    out.extend_from_slice(&0u32.to_be_bytes());
    match message {
        Message::Announce { quality, announce_interval_ms, .. } => {
            out.push(quality.priority1);
            out.push(quality.class);
            out.push(quality.accuracy);
            out.push(quality.priority2);
            out.extend_from_slice(&quality.variance.to_be_bytes());
            out.extend_from_slice(&quality.steps_removed.to_be_bytes());
            out.extend_from_slice(&announce_interval_ms.to_be_bytes());
        }
        Message::Sync { origin, .. } => {
            out.push(origin.is_some() as u8);
            if let Some(timestamp) = origin {
                put_timestamp(&mut out, *timestamp);
            }
        }
        Message::FollowUp { precise_origin, .. } => put_timestamp(&mut out, *precise_origin),
        Message::DelayReq { sent_at, .. } => put_timestamp(&mut out, *sent_at),
        Message::DelayResp { request_received_at, requester, .. } => {
            put_timestamp(&mut out, *request_received_at);
            out.extend_from_slice(&requester.0);
        }
        Message::SourceState { healthy, reason_code, .. } => {
            out.push(*healthy as u8);
            out.extend_from_slice(&reason_code.to_be_bytes());
        }
    }
    let payload_len = (out.len() - HEADER_LEN) as u32;
    out[28..32].copy_from_slice(&payload_len.to_be_bytes());
    let checksum = crc32(&out);
    out.extend_from_slice(&checksum.to_be_bytes());
    out
}

pub fn decode(frame: &[u8]) -> Result<Message> {
    if frame.len() < HEADER_LEN + 4 {
        return Err(Error::InvalidFrame("short header"));
    }
    if frame[0..4] != MAGIC {
        return Err(Error::InvalidFrame("bad magic"));
    }
    let body_end = frame.len() - 4;
    let expected = u32::from_be_bytes(frame[body_end..].try_into().unwrap());
    let actual = crc32(&frame[..body_end]);
    if expected != actual {
        return Err(Error::Checksum { expected, actual });
    }
    let payload_len = u32::from_be_bytes(frame[28..32].try_into().unwrap()) as usize;
    if HEADER_LEN + payload_len != body_end {
        return Err(Error::InvalidFrame("payload length mismatch"));
    }
    let kind = frame[4];
    let header = Header {
        domain: frame[5],
        sequence: u16::from_be_bytes(frame[6..8].try_into().unwrap()),
        source: SourceId(frame[8..16].try_into().unwrap()),
        flags: frame[16],
        correction_nanos: i64::from_be_bytes(frame[20..28].try_into().unwrap()),
    };
    let payload = &frame[HEADER_LEN..body_end];
    match kind {
        1 => {
            if payload.len() != 12 { return Err(Error::InvalidFrame("announce length")); }
            Ok(Message::Announce {
                header,
                quality: ClockQuality {
                    priority1: payload[0], class: payload[1], accuracy: payload[2], priority2: payload[3],
                    variance: u16::from_be_bytes(payload[4..6].try_into().unwrap()),
                    steps_removed: u16::from_be_bytes(payload[6..8].try_into().unwrap()),
                },
                announce_interval_ms: u32::from_be_bytes(payload[8..12].try_into().unwrap()),
            })
        }
        2 => {
            if payload.is_empty() { return Err(Error::InvalidFrame("sync length")); }
            let origin = if payload[0] == 0 { None } else { Some(read_timestamp(&payload[1..])?) };
            Ok(Message::Sync { header, origin })
        }
        3 => Ok(Message::FollowUp { header, precise_origin: read_timestamp(payload)? }),
        4 => Ok(Message::DelayReq { header, sent_at: read_timestamp(payload)? }),
        5 => {
            if payload.len() != 17 { return Err(Error::InvalidFrame("delay response length")); }
            Ok(Message::DelayResp {
                header,
                request_received_at: read_timestamp(payload)?,
                requester: SourceId(payload[9..17].try_into().unwrap()),
            })
        }
        6 => {
            if payload.len() != 3 { return Err(Error::InvalidFrame("source state length")); }
            Ok(Message::SourceState {
                header,
                healthy: payload[0] != 0,
                reason_code: u16::from_be_bytes(payload[1..3].try_into().unwrap()),
            })
        }
        _ => Err(Error::InvalidFrame("unknown message kind")),
    }
}

/// A frame whose kind this build does not model.
///
/// The entire original frame is retained verbatim, magic header, payload and
/// trailing CRC included, so a newer program can re-read it later without any
/// loss of information.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RawFrame {
    pub bytes: Vec<u8>,
}

impl RawFrame {
    /// Validate a complete frame (magic, declared length and CRC) without
    /// requiring its kind to be known.
    pub fn from_bytes(bytes: impl Into<Vec<u8>>) -> Result<Self> {
        let bytes = bytes.into();
        if bytes.len() < HEADER_LEN + 4 {
            return Err(Error::InvalidFrame("short frame"));
        }
        if bytes[0..4] != MAGIC {
            return Err(Error::InvalidFrame("bad magic"));
        }
        let payload_len = u32::from_be_bytes(bytes[28..32].try_into().unwrap()) as usize;
        let body_end = HEADER_LEN
            .checked_add(payload_len)
            .ok_or(Error::InvalidFrame("payload length overflow"))?;
        let frame_len = body_end
            .checked_add(4)
            .ok_or(Error::InvalidFrame("frame length overflow"))?;
        if frame_len > MAX_FRAME {
            return Err(Error::InvalidFrame("frame length exceeds bound"));
        }
        if frame_len != bytes.len() {
            return Err(Error::InvalidFrame("payload length mismatch"));
        }
        let expected = u32::from_be_bytes(bytes[body_end..].try_into().unwrap());
        let actual = crc32(&bytes[..body_end]);
        if expected != actual {
            return Err(Error::Checksum { expected, actual });
        }
        Ok(Self { bytes })
    }

    pub fn kind(&self) -> u8 { self.bytes[4] }
    pub fn stored_crc(&self) -> u32 {
        u32::from_be_bytes(self.bytes[self.bytes.len() - 4..].try_into().unwrap())
    }
    pub fn payload_len(&self) -> usize {
        u32::from_be_bytes(self.bytes[28..32].try_into().unwrap()) as usize
    }
    pub fn payload(&self) -> &[u8] { &self.bytes[HEADER_LEN..self.bytes.len() - 4] }

    /// Re-run the CRC check against the retained raw bytes.
    pub fn verify_crc(&self) -> Result<()> {
        let body_end = self.bytes.len() - 4;
        let expected = self.stored_crc();
        let actual = crc32(&self.bytes[..body_end]);
        if expected == actual { Ok(()) } else { Err(Error::Checksum { expected, actual }) }
    }
}

/// Either a modelled v2 [`Message`] or an explicitly ignorable extension frame
/// whose raw bytes must be preserved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Frame {
    Known(Message),
    Ignored(RawFrame),
}

impl Frame {
    pub fn kind(&self) -> u8 {
        match self {
            Self::Known(message) => message.kind(),
            Self::Ignored(raw) => raw.kind(),
        }
    }

    pub fn message(&self) -> Option<&Message> {
        match self { Self::Known(message) => Some(message), Self::Ignored(_) => None }
    }

    pub fn raw(&self) -> Option<&RawFrame> {
        match self { Self::Known(_) => None, Self::Ignored(raw) => Some(raw) }
    }
}

/// Outcome of walking a concatenated frame stream.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrameStream {
    pub frames: Vec<Frame>,
    /// Number of bytes consumed through the end of the last complete frame.
    pub valid_bytes: usize,
    /// True when trailing bytes do not form a complete frame; parsing stopped
    /// at the last valid boundary instead of failing.
    pub truncated: bool,
}

impl FrameStream {
    pub fn known_messages(&self) -> impl Iterator<Item = &Message> {
        self.frames.iter().filter_map(Frame::message)
    }
}

/// Length-delimited parse of a stream containing known v2 messages interleaved
/// with extension frames.
///
/// * Every frame's magic, declared length and CRC are validated; the check
///   covers extension frames too.
/// * An unknown kind with the high bit set ([`is_ignorable_kind`]) is skipped by
///   length and returned as [`Frame::Ignored`] with its raw bytes and CRC.
/// * An unknown kind without the high bit, a bad magic, a CRC failure on a
///   complete frame, or a declared length outside [`MAX_FRAME`] fails the whole
///   segment.
/// * A frame cut off by the end of the input ends the stream at the last valid
///   boundary and reports [`FrameStream::truncated`].
pub fn decode_stream(input: &[u8]) -> Result<FrameStream> {
    let mut frames = Vec::new();
    let mut offset = 0usize;
    let mut truncated = false;
    while offset < input.len() {
        // A partial header (or a header without its CRC) can only be a tail.
        if input.len() - offset < HEADER_LEN + 4 {
            truncated = true;
            break;
        }
        if input[offset..offset + 4] != MAGIC {
            return Err(Error::InvalidFrame("bad magic in frame stream"));
        }
        let payload_len =
            u32::from_be_bytes(input[offset + 28..offset + 32].try_into().unwrap()) as usize;
        let body_end = offset
            .checked_add(HEADER_LEN)
            .and_then(|value| value.checked_add(payload_len))
            .ok_or(Error::InvalidFrame("payload length overflow"))?;
        let frame_end = body_end
            .checked_add(4)
            .ok_or(Error::InvalidFrame("frame length overflow"))?;
        if frame_end - offset > MAX_FRAME {
            return Err(Error::InvalidFrame("frame length exceeds bound"));
        }
        if frame_end > input.len() {
            // Declared frame runs past the available bytes: a truncated tail.
            truncated = true;
            break;
        }
        let frame_bytes = &input[offset..frame_end];
        let expected = u32::from_be_bytes(frame_bytes[body_end - offset..].try_into().unwrap());
        let actual = crc32(&frame_bytes[..body_end - offset]);
        if expected != actual {
            return Err(Error::Checksum { expected, actual });
        }
        let kind = frame_bytes[4];
        if is_known_kind(kind) {
            frames.push(Frame::Known(decode(frame_bytes)?));
        } else if is_ignorable_kind(kind) {
            frames.push(Frame::Ignored(RawFrame { bytes: frame_bytes.to_vec() }));
        } else {
            return Err(Error::InvalidFrame("critical unknown message kind"));
        }
        offset = frame_end;
    }
    Ok(FrameStream { frames, valid_bytes: offset, truncated })
}

/// Build an extension frame using the same 32-byte header layout and CRC32 as
/// v2 messages, so older programs can length-skip it without understanding the
/// kind or payload.
///
/// The kind must be unknown to this build and carry the ignorable high bit; the
/// payload must keep the complete frame at or below [`MAX_FRAME`].
pub fn encode_extension(kind: u8, header: &Header, payload: &[u8]) -> Result<Vec<u8>> {
    if is_known_kind(kind) {
        return Err(Error::InvalidFrame("extension kind collides with known message"));
    }
    if !is_ignorable_kind(kind) {
        return Err(Error::InvalidFrame("extension kind must set the ignorable bit"));
    }
    if HEADER_LEN + payload.len() + 4 > MAX_FRAME {
        return Err(Error::InvalidFrame("extension frame length exceeds bound"));
    }
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len() + 4);
    out.extend_from_slice(&MAGIC);
    out.push(kind);
    out.push(header.domain);
    out.extend_from_slice(&header.sequence.to_be_bytes());
    out.extend_from_slice(&header.source.0);
    out.push(header.flags);
    out.extend_from_slice(&[0; 3]);
    out.extend_from_slice(&header.correction_nanos.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    let checksum = crc32(&out);
    out.extend_from_slice(&checksum.to_be_bytes());
    Ok(out)
}

fn put_timestamp(out: &mut Vec<u8>, timestamp: Timestamp) {
    out.push(timestamp.domain as u8);
    out.extend_from_slice(&timestamp.nanos.to_be_bytes());
}

fn read_timestamp(input: &[u8]) -> Result<Timestamp> {
    if input.len() < 9 { return Err(Error::InvalidFrame("timestamp length")); }
    let domain = ClockDomain::from_u8(input[0]).ok_or(Error::InvalidFrame("timestamp domain"))?;
    Ok(Timestamp::new(domain, i64::from_be_bytes(input[1..9].try_into().unwrap())))
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for byte in bytes {
        crc ^= *byte as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xedb8_8320 & mask);
        }
    }
    !crc
}

pub struct UdpEndpoint {
    socket: UdpSocket,
}

impl UdpEndpoint {
    pub fn bind(address: SocketAddr, timeout: Duration) -> Result<Self> {
        let socket = UdpSocket::bind(address)?;
        socket.set_read_timeout(Some(timeout))?;
        socket.set_write_timeout(Some(timeout))?;
        Ok(Self { socket })
    }

    pub fn local_addr(&self) -> Result<SocketAddr> { Ok(self.socket.local_addr()?) }

    pub fn send_to(&self, message: &Message, target: SocketAddr) -> Result<usize> {
        Ok(self.socket.send_to(&encode(message), target)?)
    }

    pub fn recv(&self) -> Result<(Message, SocketAddr)> {
        let mut buffer = [0u8; MAX_FRAME];
        let (size, peer) = self.socket.recv_from(&mut buffer)?;
        Ok((decode(&buffer[..size])?, peer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header() -> Header {
        Header { domain: 7, sequence: 42, source: SourceId::from_u64(9), flags: Header::TWO_STEP, correction_nanos: 11 }
    }

    #[test]
    fn every_message_round_trips() {
        let ts = Timestamp::new(ClockDomain::Simulated, 1234);
        let messages = vec![
            Message::Announce { header: header(), quality: ClockQuality::default(), announce_interval_ms: 250 },
            Message::Sync { header: header(), origin: None },
            Message::Sync { header: header(), origin: Some(ts) },
            Message::FollowUp { header: header(), precise_origin: ts },
            Message::DelayReq { header: header(), sent_at: ts },
            Message::DelayResp { header: header(), request_received_at: ts, requester: SourceId::from_u64(5) },
            Message::SourceState { header: header(), healthy: false, reason_code: 3 },
        ];
        for message in messages { assert_eq!(decode(&encode(&message)).unwrap(), message); }
    }

    #[test]
    fn corruption_is_detected() {
        let mut frame = encode(&Message::Sync { header: header(), origin: None });
        frame[8] ^= 0x20;
        assert!(matches!(decode(&frame), Err(Error::Checksum { .. })));
    }

    #[test]
    fn known_frame_bytes_are_frozen() {
        // The v2 encoding and CRC of a known frame must never change.
        let frame = encode(&Message::Sync { header: header(), origin: None });
        let expected: Vec<u8> = vec![
            0x50, 0x43, 0x50, 0x32, 0x02, 0x07, 0x00, 0x2a,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09,
            0x01, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0b,
            0x00, 0x00, 0x00, 0x01, 0x00,
            0xc7, 0x59, 0x3a, 0xff,
        ];
        assert_eq!(frame, expected);
        assert_eq!(frame.len(), HEADER_LEN + 1 + 4);
    }

    #[test]
    fn extension_frames_are_skipped_between_known_syncs() {
        let sync_a = encode(&Message::Sync { header: header(), origin: None });
        let extension = encode_extension(0x90, &header(), &[0xaa, 0xbb, 0xcc]).unwrap();
        let sync_b = encode(&Message::Sync {
            header: Header { sequence: 43, ..header() },
            origin: Some(Timestamp::new(ClockDomain::Simulated, 777)),
        });
        let mut stream = Vec::new();
        stream.extend_from_slice(&sync_a);
        stream.extend_from_slice(&extension);
        stream.extend_from_slice(&sync_b);

        let parsed = decode_stream(&stream).unwrap();
        assert!(!parsed.truncated);
        assert_eq!(parsed.valid_bytes, stream.len());
        assert_eq!(parsed.frames.len(), 3);
        assert!(matches!(parsed.frames[0], Frame::Known(_)));
        let Frame::Ignored(raw) = &parsed.frames[1] else { panic!("extension must be ignored") };
        // Raw bytes and the original CRC are retained verbatim.
        assert_eq!(raw.bytes, extension);
        assert_eq!(raw.kind(), 0x90);
        assert_eq!(raw.payload(), &[0xaa, 0xbb, 0xcc]);
        assert_eq!(raw.stored_crc(), 0x1275_3585);
        raw.verify_crc().unwrap();
        assert!(matches!(parsed.frames[2], Frame::Known(Message::Sync { .. })));
        assert_eq!(parsed.known_messages().count(), 2);
    }

    #[test]
    fn unknown_kind_without_ignorable_bit_fails_the_whole_stream() {
        let sync = encode(&Message::Sync { header: header(), origin: None });
        // kind 7 is reserved-critical: same framing, but it must not be skipped.
        let critical = encode_extension(0x07, &header(), &[1, 2]).unwrap_err();
        assert!(matches!(critical, Error::InvalidFrame(_)));
        let mut frame = encode_extension(0x87, &header(), &[1, 2]).unwrap();
        frame[4] = 0x07;
        // Recompute so the CRC is valid and only the kind policy can reject it.
        let checksum = crc32(&frame[..frame.len() - 4]);
        let tail = frame.len() - 4;
        frame[tail..].copy_from_slice(&checksum.to_be_bytes());
        let mut stream = sync.clone();
        stream.extend_from_slice(&frame);
        stream.extend_from_slice(&sync);
        let error = decode_stream(&stream).unwrap_err();
        assert!(matches!(error, Error::InvalidFrame(_)));
    }

    #[test]
    fn declared_length_outside_bound_fails() {
        let mut frame = encode_extension(0x80, &header(), &[1]).unwrap();
        frame[28..32].copy_from_slice(&(MAX_FRAME as u32).to_be_bytes());
        let checksum = crc32(&frame[..frame.len() - 4]);
        let tail = frame.len() - 4;
        frame[tail..].copy_from_slice(&checksum.to_be_bytes());
        assert!(matches!(decode_stream(&frame), Err(Error::InvalidFrame(_))));
    }

    #[test]
    fn truncated_extension_stops_at_last_valid_boundary() {
        let sync = encode(&Message::Sync { header: header(), origin: None });
        let extension = encode_extension(0x91, &header(), &[1, 2, 3, 4]).unwrap();
        for cut in [1, HEADER_LEN, HEADER_LEN + 2, extension.len() - 1] {
            let mut stream = sync.clone();
            stream.extend_from_slice(&extension[..cut]);
            let parsed = decode_stream(&stream).unwrap();
            assert!(parsed.truncated);
            assert_eq!(parsed.valid_bytes, sync.len());
            assert_eq!(parsed.frames.len(), 1);
            assert!(matches!(parsed.frames[0], Frame::Known(_)));
        }
    }

    #[test]
    fn bad_crc_on_complete_extension_fails_instead_of_skipping() {
        let sync = encode(&Message::Sync { header: header(), origin: None });
        let mut extension = encode_extension(0x92, &header(), &[9]).unwrap();
        let last = extension.len() - 1;
        extension[last] ^= 0x01;
        let mut stream = sync;
        stream.extend_from_slice(&extension);
        assert!(matches!(decode_stream(&stream), Err(Error::Checksum { .. })));
    }

    #[test]
    fn desync_is_a_hard_failure() {
        let sync = encode(&Message::Sync { header: header(), origin: None });
        // A full header's worth of garbage is not a partial tail: the lost
        // resynchronisation point must fail rather than be silently dropped.
        let mut stream = sync.clone();
        stream.extend_from_slice(b"XXXXyyyyzzzz000011112222333344445555");
        assert!(matches!(decode_stream(&stream), Err(Error::InvalidFrame(_))));

        // Fewer than header+CRC bytes after the last frame is still a truncation.
        let mut short = sync;
        short.extend_from_slice(b"XXXX");
        let parsed = decode_stream(&short).unwrap();
        assert!(parsed.truncated);
        assert_eq!(parsed.valid_bytes, 37);
    }

    #[test]
    fn raw_frame_round_trips_and_rejects_damage() {
        let extension = encode_extension(0xab, &header(), &[0x0f, 0xf0]).unwrap();
        let raw = RawFrame::from_bytes(extension.clone()).unwrap();
        assert_eq!(raw.kind(), 0xab);
        assert_eq!(raw.payload_len(), 2);
        assert_eq!(Frame::Ignored(raw.clone()).kind(), 0xab);
        assert!(Frame::Ignored(raw).raw().is_some());
        let mut damaged = extension;
        damaged[10] ^= 0x80;
        assert!(matches!(RawFrame::from_bytes(damaged), Err(Error::Checksum { .. })));
    }

    #[test]
    fn empty_stream_is_valid_and_not_truncated() {
        let parsed = decode_stream(&[]).unwrap();
        assert_eq!(parsed.frames.len(), 0);
        assert_eq!(parsed.valid_bytes, 0);
        assert!(!parsed.truncated);
    }
}
