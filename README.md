# PhaseCompass

PhaseCompass is a PTP-style clock discipline laboratory for a closed loopback network. It pairs two-way packet timestamps, elects a primary time source, estimates offset, path delay and frequency error, then exposes a monotonic corrected clock with an explicit error bound. Binary captures retain enough identity and decision evidence to reproduce source changes and estimator results.

The product has six production responsibilities under `src/`: `wire`, `elect`, `correlate`, `servo`, `clock` and `trace`. `lab` connects them for deterministic scenarios. The UDP binary uses the same wire codec on a real non-privileged loopback socket.

## Build and test

```bash
cargo test --all-targets
cargo build --release --locked
```

The author verification runs these commands in the pinned remote Linux Docker environment. The repository has no third-party Rust dependencies.

## Deterministic scenarios

```bash
cargo run --bin phasecompass-lab -- baseline --trace /tmp/baseline.pccap
cargo run --bin phasecompass-lab -- delay-step --trace /tmp/delay-step.pccap
cargo run --bin phasecompass-lab -- source-failover --trace /tmp/failover.pccap
cargo run --bin phasecompass-lab -- sequence-wrap
cargo run --bin phasecompass-lab -- inspect /tmp/failover.pccap
cargo run --bin phasecompass-lab -- replay /tmp/failover.pccap
```

`delay-step` injects a single path-delay spike and keeps the raw sample while the servo rejects it. `source-failover` lets the primary expire, advances the election epoch and reacquires using a backup with a different phase and rate. `sequence-wrap` covers overlapping 16-bit sequence values without using the sequence alone as identity.

## v1 stock capture and migration

The v1 format stores fixed-source timestamp samples. It intentionally has no election, decision or clock-evidence records. Generate a native v1 stock file and migrate it without changing the four raw timestamps:

```bash
cargo run --bin phasecompass-lab -- make-v1 fixtures/v1-primary.pccap
cargo run --bin phasecompass-lab -- migrate-v1 fixtures/v1-primary.pccap /tmp/v2.pccap 0102030405060708 1
cargo run --bin phasecompass-lab -- replay /tmp/v2.pccap
```

The migration assigns the supplied source and election epoch. It does not infer those values from packet arrival order.

## Real loopback UDP

In one process, bind a non-privileged master port:

```bash
cargo run --bin phasecompass-udp -- master 127.0.0.1:43190
```

Then send a probe from another process:

```bash
cargo run --bin phasecompass-udp -- probe 127.0.0.1:43190
```

The exchange prints decoded request and response frames. It does not set the host clock, open a raw socket or contact an external service.

## Trace recovery

Each capture has a versioned file header and length-delimited CRC-protected records. `inspect` reports the last valid record boundary. The library recovery API truncates only a partial tail and never silently skips a checksum failure in a complete record.

## Extension frames and forward-compatible capture

The wire stream is a sequence of length-delimited, CRC32-protected `PCP2` frames. Message kinds 1–6 are the v2 messages every implementation understands; their byte encoding and CRC never change. Future extensions set the high bit of the kind byte (`kind >= 0x80`), which marks them as *explicitly ignorable*.

`wire::decode_stream` walks concatenated frames using each frame's declared length:

- an unknown kind with the high bit set is skipped by length and returned as `Frame::Ignored(RawFrame)`. The full original bytes, including the trailing CRC, are retained so a newer program can re-read the frame without any loss;
- an unknown kind **without** the high bit, a bad magic, a declared length outside the 512-byte `MAX_FRAME`, or a CRC mismatch on a complete frame fails the whole segment rather than risking desynchronisation;
- every frame, extension frames included, is CRC-checked before it is accepted or skipped;
- a frame cut off by the end of the input ends the stream at the last valid boundary and reports `truncated`; no partial frame is persisted.

`TraceWriter::append_wire_stream` captures a stream into v2 `WireFrame` records (event kind 7), one record per frame, holding the exact on-wire bytes and CRC. `replay_wire_bytes` reconstructs the stream verbatim for another `decode_stream` pass. The same high-bit policy applies to future trace record kinds: ignorable unknown records surface as `TraceEvent::Opaque`, while unknown kinds without the bit fail the trace.

```bash
cargo run --bin phasecompass-lab -- capture-wire stream.bin capture.pccap
cargo run --bin phasecompass-lab -- replay-wire capture.pccap
```

